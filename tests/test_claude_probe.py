"""Deterministic probe safety tests; no Claude executable, login or service calls."""

import io
import json
import os
import stat
import sys
import tempfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from scripts.probe_claude_compatibility import (
    EXPECTED,
    EXPECTED_VERSION,
    analyze,
    bounded_file,
    invocation,
    main,
    run_case,
)


class ClaudeProbeTests(TestCase):
    def test_opt_in_and_valid_bounds_precede_discovery_and_state(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "unused"
            for extra in (
                [],
                ["--run-real", "--timeout", "nan"],
                ["--run-real", "--timeout", "121"],
            ):
                with (
                    self.subTest(extra=extra),
                    patch("scripts.probe_claude_compatibility.shutil.which") as discover,
                    redirect_stderr(io.StringIO()),
                    self.assertRaises(SystemExit) as error,
                ):
                    main(["--executable", "claude", "--output-dir", str(output), *extra])
                self.assertEqual(error.exception.code, 2)
                discover.assert_not_called()
                self.assertFalse(output.exists())

    def test_file_evidence_rejects_links_special_files_and_oversize(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "file"
            source.write_bytes(b"data")
            (root / "link").symlink_to(source)
            os.mkfifo(root / "fifo")
            self.assertIsNone(bounded_file(root / "link"))
            self.assertIsNone(bounded_file(root / "fifo"))
            self.assertIsNone(bounded_file(source, 3))
            self.assertEqual(bounded_file(source, 4), b"data")
            os.link(source, root / "hardlink")
            self.assertIsNone(bounded_file(source))

    def test_examples_duplicates_errors_and_reversed_order_cannot_invent_completion(self) -> None:
        init: dict[str, object] = {"type": "system", "subtype": "init"}
        final: dict[str, object] = {"type": "result", "subtype": "success", "is_error": False}
        example: dict[str, object] = {
            "type": "assistant",
            "text": '{"type":"result"} Approval required? café',
        }

        def raw(records: list[dict[str, object]]) -> bytes:
            return b"\n".join(json.dumps(r, ensure_ascii=False).encode() for r in records)

        observed = analyze(raw([init, example, final]) + b"\n\x1b[?25h\n{truncated")
        self.assertTrue(observed["ordered_init_result"])
        self.assertEqual(observed["result_count"], 1)
        self.assertEqual(observed["control_requests"], [])
        self.assertEqual(observed["diagnostic_lines"], 2)
        self.assertIsNone(observed["usage"])
        for records in ([final, init], [init, final, final], [init, init, final]):
            self.assertFalse(analyze(raw(records))["ordered_init_result"])
        self.assertTrue(analyze(raw([init, {"type": "error"}, final]))["protocol_error"])

    def fixture(
        self,
        root: Path,
        *,
        version: str = EXPECTED_VERSION,
        auth: int = 0,
        code: int = 0,
        is_error: bool = False,
        artifact: bool = True,
        extra: str = "",
    ) -> Path:
        # Synthetic events validate the probe, never establish real-client support.
        executable = root / "synthetic-client"
        help_text = " ".join(arg for arg in invocation("artifact") if arg.startswith("--"))
        executable.write_text(
            f"#!{sys.executable}\n"
            "import json, os, sys, time\n"
            "from pathlib import Path\n"
            f"if '--version' in sys.argv: print({version!r}); sys.exit(0)\n"
            f"if '--help' in sys.argv: print({help_text!r}); sys.exit(0)\n"
            f"if 'auth' in sys.argv: print('{{}}'); sys.exit({auth})\n"
            f"if {artifact!r}: Path('result.txt').write_bytes({EXPECTED.encode()!r})\n"
            "print(json.dumps({'type':'system','subtype':'init'}), flush=True)\n"
            + extra
            + f"print(json.dumps({{'type':'result','subtype':'success','is_error':{is_error!r}}}), "
            "flush=True)\n"
            f"sys.exit({code})\n",
            encoding="utf-8",
        )
        executable.chmod(0o700)
        return executable

    def test_owned_pty_requires_independent_artifact_exit_and_nonerror_result(self) -> None:
        for code, error, artifact in (
            (0, False, True),
            (1, False, True),
            (0, True, True),
            (0, False, False),
        ):
            with (
                self.subTest(code=code, error=error, artifact=artifact),
                tempfile.TemporaryDirectory() as temporary,
            ):
                root = Path(temporary).resolve()
                report = run_case(
                    self.fixture(root, code=code, is_error=error, artifact=artifact),
                    root,
                    "artifact",
                    3,
                )
                self.assertEqual(report["passed"], code == 0 and not error and artifact)
                self.assertFalse(report["profile_supported"])
                self.assertEqual(stat.S_IMODE((root / "result.json").stat().st_mode), 0o600)
                self.assertEqual(stat.S_IMODE((root / "transcript").stat().st_mode), 0o700)
                self.assertTrue(report["one_byte_utf8_replay_matches"])

    def test_unreviewed_build_and_unavailable_auth_do_not_submit(self) -> None:
        for version, auth in (("unreviewed", 0), (EXPECTED_VERSION, 1)):
            with (
                self.subTest(version=version, auth=auth),
                tempfile.TemporaryDirectory() as temporary,
            ):
                root = Path(temporary).resolve()
                executable = self.fixture(root, version=version, auth=auth)
                output = root / "evidence"
                with (
                    redirect_stdout(io.StringIO()),
                    patch("scripts.probe_claude_compatibility.run_case") as task,
                ):
                    result = main(
                        ["--executable", str(executable), "--output-dir", str(output), "--run-real"]
                    )
                self.assertEqual(result, 1)
                task.assert_not_called()
                self.assertFalse((output / "repo").exists())
                self.assertTrue((output / "blocked.json").is_file())

    def test_abrupt_kill_uses_live_anchor_and_preserves_child_exit_status(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            executable = self.fixture(root, artifact=False, extra="time.sleep(5)\n")
            report = run_case(executable, root, "abrupt", 3)
            self.assertTrue(report["passed"], report)
            self.assertEqual(report["returncode"], -9)
            self.assertEqual(report["observations"]["result_count"], 0)  # type: ignore[index]
            self.assertTrue(report["owned_group_absent"])

    def test_forced_probe_has_only_bounded_tool_and_no_permission_bypass(self) -> None:
        arguments = invocation("forced")
        self.assertIn("Bash(python3 probe_tool.py)", arguments)
        self.assertNotIn("--dangerously-skip-permissions", arguments)
        self.assertNotIn("bypassPermissions", arguments)
        self.assertIn("--safe-mode", arguments)
        with self.assertRaises(ValueError):
            invocation("unknown")

    def test_startup_refusal_requires_known_modal_and_no_selected(self) -> None:
        from scripts.probe_claude_compatibility import trust_refusal_ready

        modal = (
            b"Accessing\x1b[12Gworkspace:\n"
            + "❯ No, exit\nYes, I trust this folder\nEnter to confirm".encode()
        )
        self.assertTrue(trust_refusal_ready(modal))
        self.assertFalse(trust_refusal_ready(modal.replace("❯ No".encode(), b"  No")))
        self.assertFalse(trust_refusal_ready(b"Approval required? Enter to confirm"))

    def tool_client(self, root: Path) -> Path:
        executable = root / "synthetic-tool-client"
        executable.write_text(
            f"#!{sys.executable}\n"
            "import json, signal, subprocess, sys, time\n"
            "print(json.dumps({'type':'system','subtype':'init'}), flush=True)\n"
            "child = subprocess.Popen([sys.executable, 'probe_tool.py'], start_new_session=True)\n"
            "def cancel(*args):\n"
            "    child.terminate()\n"
            "    child.wait(timeout=2)\n"
            "    print(json.dumps({'type':'result','subtype':'error_during_execution',"
            "'is_error':True,'terminal_reason':'aborted_tools'}), flush=True)\n"
            "    sys.exit(0)\n"
            "signal.signal(signal.SIGINT, cancel)\n"
            "time.sleep(20)\n",
            encoding="utf-8",
        )
        executable.chmod(0o700)
        return executable

    def test_graceful_tool_cancellation_can_exit_zero_with_error_result(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            report = run_case(self.tool_client(root), root, "cancellation", 5)
            self.assertTrue(report["passed"], report)
            self.assertEqual(report["returncode"], 0)
            self.assertTrue(report["tool_absent_immediately_after_close"])
            self.assertTrue(report["unrelated_control_survived"])
            self.assertEqual(report["tool_cleanup_guarantee"], "unknown")
            self.assertFalse(report["profile_supported"])

    def test_forced_client_death_does_not_certify_escaped_tool_expiry_as_cleanup(self) -> None:
        from scripts.probe_codex_compatibility import cancellation_tool

        def short_tool(token: str) -> str:
            return cancellation_tool(token).replace("time.sleep(15)", "time.sleep(3)")

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            with patch("scripts.probe_claude_compatibility.cancellation_tool", short_tool):
                report = run_case(self.tool_client(root), root, "forced", 5)
            self.assertFalse(report["passed"], report)
            self.assertEqual(report["returncode"], -9)
            self.assertFalse(report["tool_absent_immediately_after_close"])
            self.assertTrue(report["tool_absent_after_expiry_budget"])
            self.assertTrue(report["unrelated_control_survived"])
            self.assertFalse(report["profile_supported"])

    def test_sanitized_real_observations_preserve_denial_and_cancellation_distinctions(
        self,
    ) -> None:
        fixture = json.loads(
            (Path(__file__).parent / "fixtures/claude_observations.json").read_text()
        )
        observed = {}
        for case, value in fixture["cases"].items():
            raw = b"\n".join(json.dumps(r, ensure_ascii=False).encode() for r in value["records"])
            self.assertEqual(len(value["raw_sha256"]), 64)
            observed[case] = analyze(raw)
        self.assertTrue(observed["artifact"]["ordered_init_result"])
        self.assertEqual(observed["denial"]["result_subtype"], "success")
        self.assertTrue(observed["denial"]["permission_denials"])
        self.assertTrue(observed["cancellation-v2"]["is_error"])
        self.assertEqual(observed["cancellation-v2"]["terminal_reason"], "aborted_tools")

    def test_unsafe_or_unreadable_marker_is_not_reported_as_absent(self) -> None:
        from scripts.probe_claude_compatibility import path_absent

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            marker = root / "marker"
            self.assertTrue(path_absent(marker))
            marker.symlink_to(root / "missing")
            self.assertFalse(path_absent(marker))
            with patch.object(Path, "lstat", side_effect=PermissionError):
                self.assertFalse(path_absent(marker))
