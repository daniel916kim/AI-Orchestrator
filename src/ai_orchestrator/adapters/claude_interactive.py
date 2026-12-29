"""Supervised file-write mode. Terminal text never confirms task completion.

Only explicitly selected, current artifact-write dialogs can receive approval.
Unknown screens retain inspection/cancellation, with no arbitrary terminal input.
"""

import codecs
import hashlib
import re
import unicodedata
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pyte

from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain.events import (
    ClientFailureObserved,
    ClientSessionObserved,
    EventScope,
    EventSource,
    ManualControlObserved,
    Observation,
    Payload,
    SubmissionObserved,
)
from ai_orchestrator.domain.models import Capabilities, Capability, ClientProfile, Failure, Support
from ai_orchestrator.domain.states import SubmissionState
from ai_orchestrator.execution import ExecutionRequest, UserInput

from .base import Invocation, ManualInputMode
from .claude_profile import FILE_TOOLS, candidate_invocation
from .claude_profile import OBSERVED_CAPABILITIES as PRINT_CAPABILITIES
from .claude_profile import validate_profile as validate_print
from .requirements import TaskRequirements

CAPABILITIES = Capabilities(
    completion=Support.SUPPORTED,
    live_input=Support.SUPPORTED,
    resume=Support.UNSUPPORTED,
    usage=Support.UNKNOWN,
    forced_cleanup=Support.UNKNOWN,
)


def validate_profile(profile: ClientProfile, requirements: TaskRequirements) -> None:
    """Retain every registered image, host and policy gate of the print boundary."""
    if not isinstance(profile, ClientProfile):
        raise ConfigurationError("interactive Claude requires a profile")
    if requirements.resume or requirements.usage:
        raise ConfigurationError("interactive Claude resume and usage are unverified")
    for capability in Capability:
        if (
            getattr(profile.capabilities, capability.value) is Support.SUPPORTED
            and getattr(CAPABILITIES, capability.value) is not Support.SUPPORTED
        ):
            raise ConfigurationError("interactive capability exceeds verified mode")
    profile.capabilities.require(Capability.COMPLETION, Capability.LIVE_INPUT)
    validate_print(
        replace(profile, adapter_kind="claude", capabilities=PRINT_CAPABILITIES),
        replace(requirements, live_input=False),
    )


class TerminalView:
    """Fixed-size screen with bounded escape strings before the terminal parser."""

    def __init__(self) -> None:
        self.screen = pyte.Screen(80, 24)
        self.stream = pyte.Stream(self.screen)
        self.decoder = codecs.getincrementaldecoder("utf-8")("strict")
        self.pending = ""
        self.fault = False
        self.alternate = False

    def feed(self, data: bytes, *, eof: bool = False) -> None:
        if self.fault:
            return
        try:
            text = self.decoder.decode(data, final=eof)
            for char in text:
                if not self.pending:
                    if char == "\x1b":
                        self.pending = char
                    elif 0x80 <= ord(char) <= 0x9F or (
                        ord(char) < 32 and char not in "\r\n\t\b\x07\x0f"
                    ):
                        self.fault = True
                        return
                    else:
                        if unicodedata.combining(char):
                            x, y = self.screen.cursor.x, self.screen.cursor.y
                            if x:
                                cell = self.screen.buffer[y][x - 1]
                            elif y:
                                cell = self.screen.buffer[y - 1][79]
                            else:
                                cell = self.screen.buffer[0][0]
                            if len(cell.data) >= 32:
                                raise ValueError("terminal grapheme exceeded bound")
                        self.stream.feed(char)
                    continue
                self.pending += char
                seq = self.pending
                if len(seq) > (4096 if seq.startswith("\x1b]") else 128):
                    self.fault = True
                    self.pending = ""
                    return
                if len(seq) < 2:
                    continue
                if seq.startswith("\x1b]"):
                    if char == "\x07" or seq.endswith("\x1b\\"):
                        self.pending = ""  # Titles/queries cannot request input.
                    continue
                if seq.startswith("\x1b["):
                    if len(seq) < 3 or not "@" <= char <= "~":
                        continue
                    # Ignore keyboard negotiation and bounded DEC display modes.
                    if char in "ABCDEFGHJKLMPSTX@dmr" and not any(c in seq[2:-1] for c in "?><"):
                        self.stream.feed(seq)
                    elif char in "hl" and seq[2:-1].startswith("?"):
                        values = seq[3:-1].split(";")
                        if not all(
                            v
                            in {
                                "25",
                                "1000",
                                "1002",
                                "1003",
                                "1004",
                                "1006",
                                "1016",
                                "1049",
                                "2004",
                                "2031",
                            }
                            for v in values
                        ):
                            raise ValueError("unsupported terminal mode")
                        if "1049" in values:
                            self.alternate = char == "h"
                        # Fixed dimensions; alternative screen entry is followed by clear/H.
                    elif char not in "cqum":
                        raise ValueError("unsupported CSI")
                    self.pending = ""
                elif seq[1] in "()" and len(seq) == 3:
                    self.stream.feed(seq)
                    self.pending = ""
                elif len(seq) == 2 and seq[1] in "78DEHM=>":
                    self.stream.feed(seq)
                    self.pending = ""
                elif len(seq) == 2 and seq[1] not in "[()]":
                    raise ValueError("unsupported escape")
            if eof and self.pending:
                self.fault = True
        except (ValueError, UnicodeError):
            self.fault = True
            self.pending = ""

    @property
    def text(self) -> str:
        return "\n".join(line.rstrip() for line in self.screen.display)


class ClaudeInteractiveAdapter:
    def __init__(self, requirements: TaskRequirements | None = None) -> None:
        self.requirements = requirements or TaskRequirements()
        self.view = TerminalView()
        self.request: ExecutionRequest | None = None
        self.scope: EventScope | None = None
        self.offered: ManualControlObserved | None = None
        self.delivered: str | None = None
        self.submitted = False
        self.identity_reported = False
        self.denied = False
        self.failure_reported = False
        self.closed = False

    def prepare(self, request: ExecutionRequest) -> Invocation:
        if self.request is not None or request.continuation_id is not None:
            raise ValueError("interactive Claude requires a fresh session")
        validate_profile(request.profile, self.requirements)
        CAPABILITIES.require(*request.required_capabilities)
        if any(
            not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_./-]{0,47}", path)
            or any(
                part.casefold() in {".git", ".claude", ".ai-orchestrator"}
                for part in Path(path).parts
            )
            for path in request.task.criteria.artifact_paths
        ):
            raise ConfigurationError("supervised artifact paths require short ordinary file names")
        if any(
            (request.workspace.path / path).exists() or (request.workspace.path / path).is_symlink()
            for path in request.task.criteria.artifact_paths
        ):
            raise ConfigurationError("supervised Claude supports new declared artifact files only")
        base = candidate_invocation(
            replace(request.profile, adapter_kind="claude", capabilities=PRINT_CAPABILITIES),
            replace(self.requirements, live_input=False),
            request.task.brief,
            request.workspace.path,
            request.session.size,
        )
        # Reuse fixed restrictions; never reuse the print protocol or preallow writes.
        args = base.arguments[: base.arguments.index("--print")]
        args += (
            "--tools",
            FILE_TOOLS,
            "--permission-mode",
            "manual",
            "--session-id",
            str(request.session.id),
            "--",
            request.task.brief,
        )
        self.request = request
        self.scope = EventScope.for_attempt(request.attempt.owner, request.session.id)
        return Invocation(
            Path(base.executable),
            args,
            base.cwd,
            base.size,
            environment=(("TERM", "xterm-256color"),),
            manual_input=ManualInputMode(True, True, identity_confirms_startup=True),
        )

    def _interface_ready(self) -> bool:
        """Pinned main-screen chrome proves startup, never submission or approval."""
        if self.view.fault or self.view.pending or not self.view.alternate:
            return False
        lines = self.view.text.splitlines()
        return (
            len(lines) >= 4
            and lines[-3].strip() == "❯"
            and all(re.fullmatch("─{20,80}", lines[index].strip()) for index in (-4, -2))
            and " ".join(lines[-1].split())
            in {
                "⏸ manual mode on · esc to interrupt",
                "⏸ manual mode on · ? for shortcuts · ← for agents",
            }
        )

    def classify(self) -> ManualControlObserved:
        text = self.view.text
        stage, body = "unknown", "unknown"
        actions: tuple[str, ...] = ()
        compact = " ".join(text.split())
        if self.view.fault or self.view.pending:
            pass
        elif not self.view.alternate and all(
            s in compact for s in ("Choose the text style", "❯ ✔ Dark mode", "Syntax theme:")
        ):
            stage, actions, body = "theme", ("theme-default",), text
        elif not self.view.alternate and all(
            s in compact for s in ("Security notes:", "responsible", "Press Enter to continue")
        ):
            stage, actions, body = "notes", ("continue-notes",), text
        elif not self.view.alternate and all(
            s in compact
            for s in (
                "Accessing workspace:",
                "/workspace",
                "❯ No, exit",
                "Yes, I trust this folder",
                "Enter to confirm",
            )
        ):
            stage, actions, body = "trust", ("trust-workspace", "deny"), text
        elif self.view.alternate and "Do you want to create" in compact:
            matches = list(re.finditer(r"Do you want to create ([^?\n]+)\?", compact))
            match = matches[-1] if matches else None
            target = match.group(1).strip() if match else ""
            # Long previews scroll the title out of the fixed viewport. Require
            # the pinned bottom dialog layout instead of guessing from prose.
            lines = text.splitlines()
            menu = next(
                (
                    i
                    for i, line in enumerate(lines)
                    if line.strip() == f"Do you want to create {target}?"
                ),
                -1,
            )
            scrolled_dialog = (
                menu > 0
                and menu + 1 < len(lines)
                and re.fullmatch("╌{20,80}", lines[menu - 1].strip()) is not None
                and lines[menu + 1].strip() == "❯ 1. Yes"
                and "2. Yes, and switch to accept edits" in " ".join(lines[menu + 2 :])
                and lines[-1].strip() == "Esc to cancel · Tab to amend"
            )
            if (
                ("Create file" in compact or scrolled_dialog)
                and self.request is not None
                and target in self.request.task.criteria.artifact_paths
                and "❯ 1. Yes" in compact
                and "3. No" in compact
                and "Esc to cancel" in compact
            ):
                stage, actions = "write", ("approve-once", "deny")
                body = text if scrolled_dialog else text[text.rfind("Create file") :]
        elif "Ctrl+D again to exit" in compact or "Ctrl-D again to exit" in compact:
            stage, actions, body = "exit-confirm", ("exit",), "exit-confirm"
        elif (
            self.submitted
            and any(line.strip() == "❯" for line in text.splitlines()[-5:])
            and "manual mode on" in compact
            and "esc to interrupt" not in compact.lower()
        ):
            stage, actions, body = "idle", ("exit",), text
        fingerprint = hashlib.sha256((stage + "\n" + body).encode()).hexdigest()
        return ManualControlObserved(stage, fingerprint, actions)

    def feed(
        self, data: bytes, *, observed_at: datetime, eof: bool = False
    ) -> tuple[Observation, ...]:
        if self.scope is None or self.request is None or self.closed:
            raise ValueError("adapter is not live")
        self.view.feed(data, eof=eof)
        payloads: list[Payload] = []
        if self.view.fault and not self.failure_reported:
            payloads.append(
                ClientFailureObserved(
                    Failure(
                        "interactive_terminal_unsupported",
                        "Terminal evidence is unsupported or malformed.",
                        True,
                    )
                )
            )
            self.failure_reported = True
        if self.denied and not self.failure_reported:
            payloads.append(
                ClientFailureObserved(
                    Failure("operator_denied", "Operator denied the pending action.")
                )
            )
            self.failure_reported = True
        control = self.classify()
        tool_errors = [
            line
            for line in self.view.text.splitlines()
            if line.lstrip().startswith("⎿")
            and line.partition("⎿")[2]
            .lstrip()
            .lower()
            .startswith(
                (
                    "error",
                    "denied",
                    "not allowed",
                    "refused",
                    "permission denied",
                    "access denied",
                )
            )
        ]
        if tool_errors and not self.failure_reported:
            payloads.append(
                ClientFailureObserved(
                    Failure(
                        "supervised_tool_uncertain",
                        "Tool rejection/error requires an unaccepted result.",
                        True,
                    )
                )
            )
            self.failure_reported = True
        if not self.identity_reported and (control.stage != "unknown" or self._interface_ready()):
            # --session-id is fixed to this fresh owned attempt's session UUID.
            payloads.append(ClientSessionObserved(str(self.request.session.id)))
            self.identity_reported = True
        if control.stage == "write" and not self.submitted:
            self.submitted = True
            payloads += [
                SubmissionObserved(SubmissionState.SUBMITTED),
            ]
        if not eof and control != self.offered and control.fingerprint != self.delivered:
            # Unknown changes never supply approval bytes. They remain inspectable.
            self.offered = control
            payloads.append(control)
        if eof:
            self.closed = True
        return tuple(Observation(self.scope, p, observed_at, EventSource.CLIENT) for p in payloads)

    def encode_input(self, response: UserInput) -> bytes:
        if self.request is None or response.owner != self.request.attempt.owner or self.closed:
            raise ValueError("input belongs to another or closed attempt")
        control = self.classify()
        if (
            control != self.offered
            or response.content not in control.actions
            or control.fingerprint == self.delivered
        ):
            raise ValueError("unselected, stale or unsupported terminal action")
        keys = {
            "theme-default": b"\r",
            "continue-notes": b"\r",
            "trust-workspace": b"\x1b[B\r",
            "approve-once": b"\r",
            "exit": b"\x04",
        }
        if response.content == "deny":
            self.denied = True
            data = b"\r" if control.stage == "trust" else b"\x1b\x1b"
        else:
            data = keys[response.content]
        self.delivered = control.fingerprint
        return data
