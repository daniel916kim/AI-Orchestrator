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
from .storage.history import client_identity, inspect_run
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
    identity = client_identity(store, event.scope.attempt_id) if event.scope.attempt_id else None
    if identity is not None:
        label = {key: identity[key] for key in ("profile", "adapter", "version")}
        print(
            f"[task={event.scope.task_id} attempt={event.scope.attempt_id} "
            f"session={event.scope.session_id} client={json.dumps(label, ensure_ascii=True)}]",
            flush=True,
        )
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
            # A committed span can end mid-line. Keep event metadata on its own
            # line even when the client's next bytes have not arrived yet.
            print(safe_display(decoder.decode(b"", final=True)), flush=True)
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
    clarification = coordinator_request(store, request_id)
    if clarification is not None:
        if clarification["run_id"] != str(run_id) or clarification["resolved"]:
            raise ProtocolError("clarification is not current for this run")
    else:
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
        print(
            "Clarification saved for task dispatch."
            if clarification
            else "Input delivery acknowledged.",
            file=sys.stderr,
            flush=True,
        )
    finally:
        # Resolution may already have consumed the claim. Release never sends response bytes.
        try:
            await client.request("release", params)
        except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
            pass  # EOF also releases ownership; an uncertain response must never be resent.


async def inspect_action(
    client: Client,
    store: Store,
    run_id: UUID,
    request_id: UUID,
    action: str,
    cursor: int,
) -> None:
    from .orchestration.inspection import Inspections

    inspections = Inspections(store)
    request = inspections.get(request_id)
    inspections.active(request_id, request.owner, request.session_id)
    if request.owner.run_id != run_id:
        raise ProtocolError("inspection belongs to another run")
    # Reject invalid selectors and cursors before claiming or reading sensitive input.
    if not request.evidence_cursor <= cursor <= inspections.cursor(request.session_id) or (
        cursor
        and not store.db.connection.execute(
            "SELECT 1 FROM events WHERE id=? AND session_id=?",
            (cursor, str(request.session_id)),
        ).fetchone()
    ):
        raise ProtocolError("invalid inspected evidence cursor")
    params: dict[str, object] = {"run_id": str(run_id), "request_id": str(request_id)}
    response = await client.request("inspection_claim", params, version=2)
    if "error" in response:
        raise ProtocolError("inspection claim rejected or unsupported")
    try:
        command: dict[str, object] = {**params, "cursor": cursor}
        if action == "input":
            if store.db.connection.execute(
                "SELECT 1 FROM input_deliveries WHERE request_id=?", (str(request_id),)
            ).fetchone():
                raise ProtocolError("input was already attempted; never replay")
            content = await read_response(
                f"Inspection {request_id}: enter one response (hidden); EOF detaches."
            )
            if content is None:
                raise InputClosed("input closed")
            command["content"] = content
            method = "manual_input"
        elif action == "confirm_completion":
            method = "confirm_completion"
        else:
            method = "inspection_action"
            command["action"] = action
        response = await client.request(method, command, version=2)
        if "error" in response:
            raise ProtocolError("inspection action rejected; do not replay input")
        result = response.get("result")
        if not isinstance(result, dict) or result.get("accepted") is not True:
            raise ProtocolError("invalid inspection reply; do not replay input")
        if action == "input" and result.get("delivery") != "uncertain":
            raise ProtocolError("invalid delivery semantics; do not replay input")
        print(
            "Write accepted; client consumption is uncertain. Do not resend."
            if action == "input"
            else "Inspection decision recorded; validation is still required.",
            file=sys.stderr,
            flush=True,
        )
    finally:
        try:
            await client.request("inspection_release", params, version=2)
        except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
            pass


def coordinator_request(store: Store, request_id: UUID) -> dict[str, object] | None:
    if not store.db.connection.execute(
        "SELECT 1 FROM sqlite_master WHERE name='coordinator_requests'"
    ).fetchone():
        return None
    row = store.db.connection.execute(
        "SELECT id,run_id,task_id,resolved FROM coordinator_requests WHERE id=?", (str(request_id),)
    ).fetchone()
    return dict(row) if row else None


def select_task(store: Store, run_id: UUID, selector: str | None) -> UUID | None:
    if selector is None:
        return None
    if not selector or len(selector.encode()) > 128:
        raise ProtocolError("invalid task selector")
    matches = {
        UUID(row[0])
        for row in store.db.connection.execute(
            "SELECT id FROM tasks WHERE run_id=? AND id=?", (str(run_id), selector)
        )
    }
    if store.db.connection.execute(
        "SELECT 1 FROM sqlite_master WHERE name='submitted_tasks'"
    ).fetchone():
        matches.update(
            UUID(row[0])
            for row in store.db.connection.execute(
                "SELECT task_id FROM submitted_tasks WHERE run_id=? AND task_key=?",
                (str(run_id), selector),
            )
        )
    if len(matches) != 1:
        raise ProtocolError("task selector is missing or ambiguous")
    return matches.pop()


def pending_requests(store: Store, run_id: UUID, task_id: UUID | None) -> list[UUID]:
    result = [
        request.id
        for request in store.inputs.pending(run_id)
        if task_id is None or request.owner.task_id == task_id
    ]
    if store.db.connection.execute(
        "SELECT 1 FROM sqlite_master WHERE name='coordinator_requests'"
    ).fetchone():
        result.extend(
            UUID(row["id"])
            for row in store.db.connection.execute(
                "SELECT id,task_id FROM coordinator_requests "
                "WHERE run_id=? AND resolved=0 ORDER BY created_at",
                (str(run_id),),
            )
            if task_id is None or row["task_id"] == str(task_id)
        )
    from ai_orchestrator.storage.recovery import require_live_request
    from ai_orchestrator.storage.repositories import StaleRecord

    actionable = []
    for identity in result:
        try:
            require_live_request(store.db, "coordinator_requests", str(identity))
        except StaleRecord:
            continue
        actionable.append(identity)
    return actionable


async def attach(
    state_dir: Path,
    run_id: UUID,
    *,
    after: int,
    follow: bool,
    allow_input: bool,
    client: Client | None,
    control: Client | None,
    task_selector: str | None = None,
    request_id: UUID | None = None,
    inspection_action: str | None = None,
    evidence_cursor: int | None = None,
) -> int:
    with Database(state_dir, read_only=True) as database:
        store = Store(database)
        snapshot = inspect_run(store, run_id)
        task_id = select_task(store, run_id, task_selector)
        if inspection_action:
            from .orchestration.inspection import Inspections

            if request_id is None or evidence_cursor is None or control is None:
                raise ProtocolError("inspection needs a request, cursor and live supervisor")
            selected = Inspections(store).get(request_id)
            Inspections(store).active(request_id, selected.owner, selected.session_id)
            if selected.owner.run_id != run_id or (
                task_id is not None and selected.owner.task_id != task_id
            ):
                raise ProtocolError("inspection belongs to another run/task")
        elif request_id is not None and request_id not in pending_requests(store, run_id, task_id):
            raise ProtocolError("selected request is not pending for this run/task")
        if allow_input and not snapshot.get("graph"):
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
                if task_id is None or event.scope.task_id in (None, task_id):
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
        if inspection_action:
            assert control is not None and request_id is not None and evidence_cursor is not None
            input_task = asyncio.create_task(
                inspect_action(
                    control, store, run_id, request_id, inspection_action, evidence_cursor
                )
            )
        answered: set[UUID] = set()
        try:
            while True:
                if allow_input and input_task is None:
                    candidates = [
                        identity
                        for identity in pending_requests(store, run_id, task_id)
                        if identity not in answered
                        and (request_id is None or identity == request_id)
                    ]
                    if len(candidates) > 1:
                        raise ProtocolError(
                            "multiple requests are pending; select --task or --request"
                        )
                    if candidates:
                        assert control is not None
                        identity = candidates[0]
                        input_task = asyncio.create_task(answer(control, store, run_id, identity))
                        answered.add(identity)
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
                if task_id is None or event.scope.task_id in (None, task_id):
                    present(event, store)
                cursor = event.id
        finally:
            pending = [task for task in (waiting, input_task) if task is not None]
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
