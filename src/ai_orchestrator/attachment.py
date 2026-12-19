"""Escaped event presentation and explicitly claimed input; never owns a PTY."""

import asyncio
import codecs
import json
import os
import stat
import sys
import termios
from pathlib import Path
from uuid import UUID

from .domain.events import Event, OutputRecorded
from .domain.models import Capability, InputKind
from .orchestration.ipc import Client, ProtocolError, receive
from .storage.database import Database
from .storage.history import inspect_run
from .storage.repositories import Store
from .transport.pty import safe_display

TERMINAL = {"succeeded", "failed", "cancelled", "interrupted"}


class InputClosed(Exception):
    """An operator closed stdin; distinct from a lost IPC reply."""


def outcome(snapshot: dict[str, object]) -> str:
    run = snapshot["run"]
    assert isinstance(run, dict)
    return str(run["record"]["state"])


def present(event: Event, store: Store) -> None:
    payload = event.payload
    if isinstance(payload, OutputRecorded):
        expected = f"transcripts/{event.scope.session_id}/raw.bin"
        if event.scope.session_id is None or payload.path != expected:
            raise ProtocolError("transcript does not belong to this session")
        session = store.sessions.get(event.scope.session_id)
        if (
            session.owner.run_id != event.scope.run_id
            or session.owner.attempt_id != event.scope.attempt_id
        ):
            raise ProtocolError("transcript scope mismatch")
        path = store.db.paths.resolve(expected)
        if path != store.db.paths.root / expected:
            raise ProtocolError("transcript symlink rejected")
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(descriptor)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
                or payload.offset + payload.length > info.st_size
            ):
                raise ProtocolError("unsafe or incomplete transcript")
            os.lseek(descriptor, payload.offset, os.SEEK_SET)
            remaining = payload.length
            # Decode each committed output span independently: no raw terminal controls survive.

            decoder = codecs.getincrementaldecoder("utf-8")("replace")
            while remaining:
                chunk = os.read(descriptor, min(65536, remaining))
                if not chunk:
                    raise ProtocolError("transcript ended before committed output")
                remaining -= len(chunk)
                print(safe_display(decoder.decode(chunk)), end="", flush=True)
            print(safe_display(decoder.decode(b"", final=True)), end="", flush=True)
        finally:
            os.close(descriptor)

    # JSON escapes event-supplied controls, including ESC, CR, and Unicode format controls.
    print(json.dumps(event.to_dict(), ensure_ascii=True), flush=True)


async def read_response(prompt: str) -> str | None:
    """Read one bounded line without terminal echo or an uninterruptible input thread."""
    descriptor = sys.stdin.fileno()
    loop = asyncio.get_running_loop()
    future: asyncio.Future[str | None] = loop.create_future()
    original = termios.tcgetattr(descriptor) if os.isatty(descriptor) else None
    buffer = bytearray()

    def ready() -> None:
        if future.done():
            return
        try:
            chunk = os.read(descriptor, 1)
            if not chunk:
                future.set_result(None)
            elif chunk == b"\n":
                future.set_result(buffer.decode("utf-8"))
            elif len(buffer) >= 4096:
                future.set_exception(ProtocolError("input exceeds 4096 bytes"))
            else:
                buffer.extend(chunk)
        except UnicodeError:
            future.set_exception(ProtocolError("input must be UTF-8"))
        except OSError as error:
            future.set_exception(error)

    try:
        if original is not None:
            hidden = list(original)
            hidden[3] &= ~termios.ECHO
            termios.tcsetattr(descriptor, termios.TCSANOW, hidden)
        print(prompt, file=sys.stderr, flush=True)
        info = os.fstat(descriptor)
        if stat.S_ISREG(info.st_mode) or (
            stat.S_ISCHR(info.st_mode) and info.st_rdev == os.stat(os.devnull).st_rdev
        ):
            while not future.done():
                ready()
        else:
            loop.add_reader(descriptor, ready)
        return await future
    finally:
        loop.remove_reader(descriptor)
        if original is not None:
            termios.tcflush(descriptor, termios.TCIFLUSH)
            termios.tcsetattr(descriptor, termios.TCSANOW, original)
            print(file=sys.stderr, flush=True)


async def answer(client: Client, store: Store, run_id: UUID, request_id: UUID) -> None:
    request = store.inputs.get(request_id)
    if (
        request.owner.run_id != run_id
        or request.status.value != "pending"
        or not request.confirmed
        or request.kind is InputKind.UNKNOWN
    ):
        raise ProtocolError("input is not a confirmed current request")
    attempt = store.attempts.get(request.owner.attempt_id)
    profile = store.profiles.get(attempt.profile_id)
    try:
        profile.capabilities.require(Capability.LIVE_INPUT)
    except ValueError as error:
        raise ProtocolError("live input is unsupported") from error
    params: dict[str, object] = {"run_id": str(run_id), "request_id": str(request_id)}
    response = await client.request("claim", params)
    if "error" in response:
        raise ProtocolError("input claim rejected; another attachment may own it")
    try:
        content = await read_response(
            f"Input request {request_id}: enter one response (hidden); EOF detaches."
        )
        if content is None:
            raise InputClosed("input closed")
        response = await client.request("respond", {**params, "content": content})
        if "error" in response:
            raise ProtocolError("response rejected; delivery may be uncertain; do not resend")
        print("Input delivery acknowledged.", file=sys.stderr, flush=True)
    finally:
        # Resolution may already have consumed the claim. Release never sends response bytes.
        try:
            await client.request("release", params)
        except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
            pass  # EOF also releases ownership; an uncertain response must never be resent.


async def attach(
    state_dir: Path,
    run_id: UUID,
    *,
    after: int,
    follow: bool,
    allow_input: bool,
    client: Client | None,
    control: Client | None,
) -> int:
    with Database(state_dir, read_only=True) as database:
        store = Store(database)
        snapshot = inspect_run(store, run_id)
        if allow_input:
            profiles = snapshot["profiles"]
            assert isinstance(profiles, list)
            if not profiles or any(
                profile["record"]["capabilities"]["live_input"] != "supported"
                for profile in profiles
            ):
                raise ProtocolError("this run does not support live input")
        cursor = after
        # Replay from a bounded committed snapshot; live IPC replays anything committed later.
        high_water = int(str(snapshot["last_event_id"]))
        while cursor < high_water:
            events = store.events.list(run_id, after_id=cursor, limit=128)
            if not events:
                break
            for event in events:
                if event.id > high_water:
                    break
                present(event, store)
                cursor = event.id
        if not follow or outcome(snapshot) in TERMINAL:
            return 5 if outcome(snapshot) in TERMINAL - {"succeeded"} else 0
        if client is None:
            raise ConnectionError("supervisor unavailable; use --no-follow for saved history")
        response = await client.request("subscribe", {"run_id": str(run_id), "after": cursor})
        if "error" in response:
            raise ProtocolError("subscription rejected")
        waiting: asyncio.Task[dict[str, object]] | None = None
        input_task: asyncio.Task[None] | None = None
        answered: set[UUID] = set()
        try:
            while True:
                if allow_input and input_task is None:
                    for request in store.inputs.pending(run_id):
                        if request.id not in answered:
                            assert control is not None
                            input_task = asyncio.create_task(
                                answer(control, store, run_id, request.id)
                            )
                            answered.add(request.id)
                            break
                if input_task is not None and input_task.done():
                    await input_task
                    input_task = None
                snapshot = inspect_run(store, run_id)
                if outcome(snapshot) in TERMINAL and cursor >= int(str(snapshot["last_event_id"])):
                    return 0 if outcome(snapshot) == "succeeded" else 5
                if waiting is None:
                    waiting = asyncio.create_task(receive(client.reader, idle=True))
                done, _ = await asyncio.wait({waiting}, timeout=0.1)
                if not done:
                    continue
                message = waiting.result()
                waiting = None
                result = message.get("result")
                if not isinstance(result, dict) or "event" not in result:
                    raise ProtocolError("invalid subscription event")
                event = Event.from_dict(result["event"])
                if event.scope.run_id != run_id or event.id <= cursor:
                    raise ProtocolError("invalid subscription order or ownership")
                present(event, store)
                cursor = event.id
        finally:
            pending = [task for task in (waiting, input_task) if task is not None]
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
