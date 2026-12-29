"""IPC client and local history presentation; the supervisor alone owns execution."""

import argparse
import asyncio
import json
import signal
import sqlite3
import sys
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid4

from ai_orchestrator import __version__
from ai_orchestrator.attachment import InputClosed, attach
from ai_orchestrator.config import AppConfig, ConfigurationError, load_config
from ai_orchestrator.orchestration.ipc import Client, ProtocolError, identifier
from ai_orchestrator.orchestration.planning import load_submission
from ai_orchestrator.orchestration.submission import SpecificationError
from ai_orchestrator.orchestration.supervisor import configuration_digest, ensure_running
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.history import inspect_plan, inspect_run, list_runs
from ai_orchestrator.storage.repositories import Store


class Rejected(RuntimeError):
    """A service rejected a well-formed operation."""


def _uuid(value: str) -> UUID:
    try:
        return identifier(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("expected a canonical UUID") from error


def _cursor(value: str) -> int:
    try:
        result = int(value)
        if not 0 <= result <= 2**63 - 1:
            raise ValueError()
        return result
    except ValueError as error:
        raise argparse.ArgumentTypeError("cursor must be an integer in [0, 2^63-1]") from error


def _selection(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--config", type=Path, default=argparse.SUPPRESS, help="Explicit TOML configuration"
    )
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=argparse.SUPPRESS,
        help="Override the configured state directory",
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ai-orchestrator", description=__doc__)
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    _selection(parser)
    groups = parser.add_subparsers(dest="group")
    run = groups.add_parser("run", help="Submit, inspect, attach to, or cancel a run")
    _selection(run)
    commands = run.add_subparsers(dest="command", required=True)
    start = commands.add_parser(
        "start", help="Admit a task, graph or goal; print its durable run ID"
    )
    start.add_argument("--spec", type=Path, required=True)
    start.add_argument("--request-id", type=_uuid, help="Reuse this ID after an uncertain reply")
    listing = commands.add_parser("list", help="List committed history; never start a service")
    listing.add_argument("--after", type=_uuid, help="List after this run ID (UUID order)")
    inspect = commands.add_parser("inspect", help="Inspect committed evidence, including offline")
    inspect.add_argument("run_id", type=_uuid)
    plan = commands.add_parser("plan", help="Inspect or decide an exact saved proposal")
    plan.add_argument("run_id", type=_uuid)
    decision = plan.add_mutually_exclusive_group()
    decision.add_argument("--accept", action="store_true")
    decision.add_argument("--reject", action="store_true")
    plan.add_argument("--proposal-id", type=_uuid)
    plan.add_argument("--revision", type=_cursor)
    plan.add_argument("--digest")
    attachment = commands.add_parser(
        "attach", help="Replay/follow; Ctrl-C detaches without cancellation"
    )
    attachment.add_argument("run_id", type=_uuid)
    attachment.add_argument("--after", type=_cursor, default=0, help="Replay events after this ID")
    attachment.add_argument("--task", help="Show one task by exact key or canonical UUID")
    attachment.add_argument(
        "--request", type=_uuid, help="Select an exact request for --input or --inspection-action"
    )
    attachment.add_argument(
        "--no-follow", action="store_true", help="Replay saved history and exit"
    )
    attachment.add_argument(
        "--input",
        action="store_true",
        help="Claim confirmed supported input; read hidden responses from stdin",
    )
    attachment.add_argument(
        "--inspection-action",
        choices=("wait", "continue", "input", "confirm_completion"),
        help="Act on an exact inspection request; requires --request and --evidence-cursor",
    )
    attachment.add_argument("--evidence-cursor", type=_cursor, help="Inspected session event ID")
    cancel = commands.add_parser("cancel", help="Request cancellation; cleanup is separate")
    cancel.add_argument("run_id", type=_uuid)
    export = commands.add_parser(
        "export", help="Export private offline evidence to a new directory"
    )
    export.add_argument("run_id", type=_uuid)
    export.add_argument("destination", type=Path)
    export.add_argument(
        "--include-transcripts",
        action="store_true",
        help="Include output that may contain secrets; content is not redacted",
    )
    exported = commands.add_parser("inspect-export", help="Verify and inspect a portable export")
    exported.add_argument("destination", type=Path)
    for command in (start, listing, inspect, plan, attachment, cancel, export, exported):
        _selection(command)
    recovery = groups.add_parser("recovery", help="Inspect lost work and reconcile exact records")
    _selection(recovery)
    recovery_commands = recovery.add_subparsers(dest="command", required=True)
    recovery_inspect = recovery_commands.add_parser(
        "inspect", help="Read recovery history, including offline"
    )
    recovery_inspect.add_argument("--run", dest="run_id", type=_uuid)
    recovery_inspect.add_argument("--after", type=_uuid)
    reconcile = recovery_commands.add_parser(
        "reconcile", help="Resolve one record using verified evidence"
    )
    reconcile.add_argument("recovery_id", type=_uuid)
    reconcile.add_argument("--expected-revision", type=_cursor, required=True)
    for command in (recovery_inspect, reconcile):
        _selection(command)
    cleanup = groups.add_parser("cleanup", help="Preview or delete exact owned resources offline")
    _selection(cleanup)
    cleanup_commands = cleanup.add_subparsers(dest="command", required=True)
    for name in ("preview", "execute"):
        command = cleanup_commands.add_parser(name)
        command.add_argument("run_id", type=_uuid)
        if name == "execute":
            command.add_argument(
                "--resource",
                action="append",
                required=True,
                help="Exact resource ID from preview; repeat for each selection",
            )
        _selection(command)
    service = groups.add_parser("supervisor", help="Manage the detached service")
    _selection(service)
    services = service.add_subparsers(dest="command", required=True)
    for name in ("start", "status", "stop"):
        _selection(services.add_parser(name))
    return parser


def _result(response: dict[str, object]) -> object:
    if "error" in response:
        # Codes are server-controlled, never reflect request or response text.
        code = response["error"]
        if not isinstance(code, str):
            raise ProtocolError("invalid service error")
        known = {
            "busy",
            "request_rejected",
            "submission_rejected",
            "reconciliation_required",
            "request_id_conflict",
            "cleanup_unresolved",
            "storage_unavailable",
            "unsupported_operation",
            "unsupported_version",
        }
        raise Rejected(str(code) if code in known else "request_rejected")
    if "result" not in response:
        raise ProtocolError("missing service result")
    return response["result"]


async def _existing(config: AppConfig, config_path: Path | None) -> Client:
    # A missing service must not create directories, initialize SQLite, or spawn execution.
    client = await Client.connect(config.state_dir)
    if config_path is not None:
        try:
            status = _result(await client.request("status"))
            if not isinstance(status, dict) or status.get("config_digest") != configuration_digest(
                config
            ):
                raise ConfigurationError("running supervisor uses different configuration")
        except BaseException:
            await client.close()
            raise
    return client


def _offline(config: AppConfig, args: argparse.Namespace) -> object:
    try:
        with Database(config.state_dir, read_only=True) as database:
            store = Store(database)
            if args.group == "recovery":
                from ai_orchestrator.storage.recovery import RecoveryRepository

                return RecoveryRepository(database).inspect(
                    run_id=str(args.run_id) if args.run_id else None,
                    after=str(args.after) if args.after else "",
                )
            if args.command == "inspect":
                return inspect_run(store, args.run_id)
            if args.command == "plan":
                return inspect_plan(store, args.run_id)
            cursor = str(args.after) if args.after else ""
            return list_runs(store, cursor)
    except FileNotFoundError:
        if args.command == "list":
            return []
        raise Rejected("run not found") from None


async def _execute(args: argparse.Namespace, config: AppConfig, config_path: Path | None) -> int:
    params: dict[str, object]
    result: object
    if args.group == "cleanup" or (
        args.group == "run" and args.command in {"export", "inspect-export"}
    ):
        from ai_orchestrator.orchestration.maintenance import (
            MaintenanceError,
            cleanup_execute,
            cleanup_preview,
            export_run,
            inspect_export,
        )

        try:
            if args.group == "cleanup":
                result = (
                    cleanup_preview(config.state_dir, args.run_id)
                    if args.command == "preview"
                    else cleanup_execute(config.state_dir, args.run_id, args.resource)
                )
            elif args.command == "inspect-export":
                result = inspect_export(args.destination)
            else:
                result = export_run(
                    config.state_dir,
                    args.run_id,
                    args.destination,
                    transcripts=args.include_transcripts,
                )
        except MaintenanceError as error:
            print(f"Refused: {error}.", file=sys.stderr)
            return 4
        print(json.dumps(result, indent=2, ensure_ascii=True))
        return 0
    if args.group == "recovery":
        if args.command == "inspect":
            params = {
                "run_id": str(args.run_id) if args.run_id else None,
                "after": str(args.after) if args.after else "",
            }
        else:
            params = {
                "recovery_id": str(args.recovery_id),
                "expected_revision": args.expected_revision,
            }
        try:
            client = await _existing(config, config_path)
        except (FileNotFoundError, ConnectionRefusedError):
            if args.command != "inspect":
                raise Rejected("reconciliation_required") from None
            result = _offline(config, args)
        else:
            try:
                result = _result(
                    await client.request("recovery_" + args.command, params, version=3)
                )
            finally:
                await client.close()
        print(json.dumps(result, indent=2, ensure_ascii=True))
        return 0
    if args.group == "run" and args.command == "plan":
        deciding = args.accept or args.reject
        target = (args.proposal_id, args.revision, args.digest)
        if deciding != all(value is not None for value in target) or (
            not deciding and any(value is not None for value in target)
        ):
            raise SpecificationError(
                "review decisions require --proposal-id, --revision and --digest"
            )
        params = {"run_id": str(args.run_id)}
        if deciding:
            params.update(
                proposal_id=str(args.proposal_id), revision=args.revision, digest=args.digest
            )
        try:
            client = await _existing(config, config_path)
        except (FileNotFoundError, ConnectionRefusedError):
            if deciding:
                raise Rejected("review requires a running supervisor") from None
            result = _offline(config, args)
        else:
            try:
                method = "plan_accept" if args.accept else "plan_reject" if args.reject else "plan"
                result = _result(await client.request(method, params, version=4))
            finally:
                await client.close()
        print(json.dumps(result, indent=2, ensure_ascii=True))
        return 0
    if args.group == "run" and args.command in {"list", "inspect"}:
        try:
            client = await _existing(config, config_path)
        except (FileNotFoundError, ConnectionRefusedError):
            result = _offline(config, args)
        else:
            try:
                params = (
                    {"run_id": str(args.run_id)}
                    if args.command == "inspect"
                    else {"after": str(args.after) if args.after else ""}
                )
                result = _result(await client.request(args.command, params))
            finally:
                await client.close()
        print(json.dumps(result, indent=2, ensure_ascii=True))
        return 0
    if args.group == "run" and args.command == "start":
        try:
            spec = load_submission(args.spec)
        except OSError as error:
            raise SpecificationError("cannot read task specification") from error
        identity = args.request_id or uuid4()
        print(
            f"Start request ID: {identity}; reuse it if the reply is lost.",
            file=sys.stderr,
            flush=True,
        )
        client = await ensure_running(config.state_dir, config_path=config_path)
        try:
            result = _result(
                await client.request(
                    "start",
                    {"spec": spec.to_mapping()},
                    request_id=identity,
                    version=4 if spec.schema_version == 4 else 1,
                )
            )
            if not isinstance(result, dict) or "run_id" not in result:
                raise ProtocolError("start result has no run ID")
            print(identifier(result["run_id"]))
        finally:
            await client.close()
        return 0
    if args.group == "run" and args.command == "attach":
        stream_client: Client | None = None
        control: Client | None = None
        try:
            if not args.no_follow:
                try:
                    stream_client = await _existing(config, config_path)
                except (FileNotFoundError, ConnectionRefusedError):
                    pass  # Completed history remains replayable without a service.
            if args.input or args.inspection_action:
                if stream_client is None:
                    raise ConnectionError("input requires a running supervisor")
                control = await _existing(config, config_path)
            return await attach(
                config.state_dir,
                args.run_id,
                after=args.after,
                follow=not args.no_follow,
                allow_input=args.input,
                client=stream_client,
                control=control,
                task_selector=args.task,
                request_id=args.request,
                inspection_action=args.inspection_action,
                evidence_cursor=args.evidence_cursor,
            )
        finally:
            for connection in (stream_client, control):
                if connection is not None:
                    await connection.close()
    client = (
        await ensure_running(config.state_dir, config_path=config_path)
        if args.group == "supervisor" and args.command == "start"
        else await _existing(config, config_path)
    )
    try:
        method = "status" if args.command in {"start", "status"} else args.command
        params = {"run_id": str(args.run_id)} if args.group == "run" else {}
        result = _result(await client.request(method, params))
        print(json.dumps(result, indent=2, ensure_ascii=True))
        if args.command == "cancel":
            print(
                "Cancellation acknowledged; inspect cleanup events for completion.", file=sys.stderr
            )
        if args.command == "stop":
            print(
                "Shutdown requested; service remains available if cleanup cannot be confirmed.",
                file=sys.stderr,
            )
    finally:
        await client.close()
    return 0


async def _run(args: argparse.Namespace, config: AppConfig, config_path: Path | None) -> int:
    task = asyncio.current_task()
    assert task is not None
    terminated = False

    def detach() -> None:
        nonlocal terminated
        terminated = True
        task.cancel()

    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, detach)
    try:
        return await _execute(args, config, config_path)
    except asyncio.CancelledError:
        if terminated:
            return 143
        raise
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.group is None:
        parser.print_help()
        return 0
    if args.group == "run" and args.command == "attach" and args.input and args.no_follow:
        parser.error("--input requires follow mode")
    if (
        args.group == "run"
        and args.command == "attach"
        and args.request
        and not (args.input or args.inspection_action)
    ):
        parser.error("--request requires --input or --inspection-action")
    if args.group == "run" and args.command == "attach":
        if args.inspection_action and (
            args.input or args.no_follow or args.request is None or args.evidence_cursor is None
        ):
            parser.error("--inspection-action requires follow, --request, --evidence-cursor")
        if args.evidence_cursor is not None and not args.inspection_action:
            parser.error("--evidence-cursor requires --inspection-action")
    config_path: Path | None = getattr(args, "config", None)
    try:
        try:
            config = load_config(config_path)
        except OSError as error:
            raise ConfigurationError("cannot read configuration") from error
        if hasattr(args, "state_dir"):
            config = replace(config, state_dir=args.state_dir.expanduser().absolute())
        return asyncio.run(_run(args, config, config_path))
    except KeyboardInterrupt:
        print(
            "Detached; execution continues. Use run cancel to request cancellation.",
            file=sys.stderr,
        )
        return 130
    except InputClosed:
        print("Detached; execution continues.", file=sys.stderr)
        return 0
    except (ConfigurationError, SpecificationError, PermissionError, ValueError) as error:
        # Do not echo arbitrary config/spec/input contents or exception values.
        if isinstance(error, ProtocolError):
            print(
                "Request rejected or incompatible protocol; input was not retried.", file=sys.stderr
            )
            return 4
        print("Invalid configuration, task specification, or unsafe local path.", file=sys.stderr)
        return 2
    except Rejected as error:
        print(f"Request rejected: {error}.", file=sys.stderr)
        return 4
    except KeyError:
        print("Run not found in the selected state directory.", file=sys.stderr)
        return 4
    except (OSError, TimeoutError, asyncio.IncompleteReadError, sqlite3.Error, RuntimeError):
        print("Supervisor or history unavailable; no automatic retry was made.", file=sys.stderr)
        return 3
