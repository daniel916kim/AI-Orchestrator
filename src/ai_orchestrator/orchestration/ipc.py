"""Bounded local protocol and OS-held supervisor ownership. No saved-PID signaling."""

import asyncio
import fcntl
import json
import os
import socket
import stat
import struct
from pathlib import Path
from types import TracebackType
from uuid import UUID, uuid4

from ai_orchestrator.storage.paths import private_directory, require_private

VERSION = 1
MAX_MESSAGE = 256 * 1024
MAX_SOCKET_PATH = 103  # Darwin's sockaddr_un.sun_path includes a terminating NUL.
IO_SECONDS = 5.0


class ProtocolError(ValueError):
    """Malformed, oversized, or incompatible IPC message."""


class AlreadyRunning(RuntimeError):
    """An OS-held lock belongs to another supervisor."""


def identifier(value: object) -> UUID:
    if not isinstance(value, str):
        raise ProtocolError("expected UUID")
    result = UUID(value)
    if str(result) != value:
        raise ProtocolError("expected canonical UUID")
    return result


def _pairs(items: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in items:
        if key in result:
            raise ProtocolError("duplicate key")
        result[key] = value
    return result


def _constant(value: str) -> object:
    raise ProtocolError("non-finite number")


async def receive(reader: asyncio.StreamReader, *, idle: bool = False) -> dict[str, object]:
    # Human input owners may remain idle; once a frame begins it must finish promptly.
    prefix = await reader.readexactly(1) if idle else b""
    async with asyncio.timeout(IO_SECONDS):
        length = struct.unpack("!I", prefix + await reader.readexactly(4 - len(prefix)))[0]
        if not 0 < length <= MAX_MESSAGE:
            raise ProtocolError("message size exceeds protocol limit")
        raw = await reader.readexactly(length)
    try:
        data: object = json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, UnicodeError, RecursionError) as error:
        raise ProtocolError("invalid JSON message") from error
    if not isinstance(data, dict):
        raise ProtocolError("expected message object")
    return data


async def send(writer: asyncio.StreamWriter, data: dict[str, object]) -> None:
    raw = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
    if len(raw) > MAX_MESSAGE:
        raise ProtocolError("message size exceeds protocol limit")
    writer.write(struct.pack("!I", len(raw)) + raw)
    async with asyncio.timeout(IO_SECONDS):
        await writer.drain()


async def close_writer(writer: asyncio.StreamWriter) -> None:
    """Bound shutdown even when a peer never drains buffered output."""
    writer.close()
    try:
        async with asyncio.timeout(1.0):
            await writer.wait_closed()
    except (OSError, TimeoutError):
        writer.transport.abort()


def endpoint(state_dir: Path, *, create: bool = True) -> Path:
    state = state_dir.absolute()
    if create:
        private_directory(state)
    else:
        require_private(state, directory=True)
    directory = state / "service"
    if create:
        private_directory(directory)
    else:
        require_private(directory, directory=True)
    path = directory / "ipc.sock"
    if len(os.fsencode(path)) > MAX_SOCKET_PATH:
        raise ValueError(
            "supervisor socket path exceeds 103 bytes; choose a shorter state directory"
        )
    return path


def check_socket(path: Path) -> None:
    require_private(path.parent, directory=True)
    info = path.lstat()
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError("IPC endpoint must be a private socket owned by this user")


class Ownership:
    """Hold flock for the service lifetime, including socket removal and DB shutdown."""

    def __init__(self, state_dir: Path) -> None:
        self.path = endpoint(state_dir)
        self.fd = -1
        self.socket_identity: tuple[int, int] | None = None

    def __enter__(self) -> "Ownership":
        path = self.path.parent / "owner.lock"
        self.fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            require_private(path, directory=False)
            if os.fstat(self.fd).st_nlink != 1:
                raise PermissionError("ownership lock must not have hard links")
            try:
                fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise AlreadyRunning("supervisor already owns this state directory") from error
            if self.path.exists() or self.path.is_symlink():
                check_socket(self.path)
                self.path.unlink()
        except BaseException:
            os.close(self.fd)
            self.fd = -1
            raise
        return self

    def bound(self) -> None:
        os.chmod(self.path, 0o600)
        check_socket(self.path)
        info = self.path.lstat()
        self.socket_identity = (info.st_dev, info.st_ino)

    def listener(self) -> socket.socket:
        """Publish only a socket that already has private permissions and is listening."""
        if self.fd < 0:
            raise RuntimeError("socket publication requires exclusive ownership")
        temporary = self.path.with_name(".bind")
        if temporary.exists() or temporary.is_symlink():
            check_socket(temporary)
            temporary.unlink()
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            listener.bind(str(temporary))
            os.chmod(temporary, 0o600)
            check_socket(temporary)
            listener.listen(socket.SOMAXCONN)
            temporary.replace(self.path)
            self.bound()
            return listener
        except BaseException:
            listener.close()
            if temporary.exists() or temporary.is_symlink():
                check_socket(temporary)
                temporary.unlink()
            raise

    def __exit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            if self.socket_identity is not None:
                try:
                    check_socket(self.path)
                    info = self.path.lstat()
                    if (info.st_dev, info.st_ino) == self.socket_identity:
                        self.path.unlink()
                except FileNotFoundError:
                    pass
        finally:
            os.close(self.fd)
            self.fd = -1


class Client:
    """One connection; claims belong to this connection and are released on EOF."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer

    @classmethod
    async def connect(cls, state_dir: Path) -> "Client":
        path = endpoint(state_dir, create=False)
        check_socket(path)
        async with asyncio.timeout(IO_SECONDS):
            reader, writer = await asyncio.open_unix_connection(path, limit=MAX_MESSAGE + 4)
        return cls(reader, writer)

    async def request(
        self,
        method: str,
        params: dict[str, object] | None = None,
        *,
        request_id: UUID | None = None,
        version: int = VERSION,
    ) -> dict[str, object]:
        identity = str(request_id or uuid4())
        await send(
            self.writer,
            {"version": version, "id": identity, "method": method, "params": params or {}},
        )
        response = await receive(self.reader)
        if response.get("version") != version or response.get("id") != identity:
            raise ProtocolError("mismatched response")
        return response

    async def close(self) -> None:
        await close_writer(self.writer)
