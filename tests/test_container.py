"""Container ownership, fail-closed policy, and optional real Linux process cleanup."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import replace
from pathlib import Path
from unittest import TestCase, skipUnless
from unittest.mock import patch
from uuid import uuid4

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.adapters.codex_linux import VERIFIED_LINUX_IMAGES, validate_linux_profile
from ai_orchestrator.adapters.codex_profile import (
    OBSERVED_CAPABILITIES,
    TESTED_VERSION,
    CodexRequirements,
)
from ai_orchestrator.config import AppConfig, ConfigurationError
from ai_orchestrator.domain.models import (
    ClientProfile,
    ContainerSettings,
    CredentialLayout,
    SandboxMode,
)
from ai_orchestrator.storage import codec
from ai_orchestrator.transport.container import ContainerError, ContainerScope
from ai_orchestrator.transport.pty import PtyConfig, PtyTransport

IMAGE = "sha256:" + "a" * 64
CID = "b" * 64


# Docker Desktop shares /private/tmp; a Linux engine sees the host temporary directory.
ENGINE_TMP = "/private/tmp" if sys.platform == "darwin" else None


class SimulatedScope(ContainerScope):
    """Trusted unit dependency modelling daemon replies, not containment evidence."""

    def __init__(self, directory: Path) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.exists = False
        self.foreign = False
        self.unavailable = False
        self.fail_create = False
        self.item: dict[str, object] = {}
        super().__init__(
            Path(sys.executable), ContainerSettings(IMAGE, Path("/engine.sock")), directory
        )

    def _engine(self) -> None:
        if self.unavailable:
            raise ContainerError("engine unavailable")
        self.engine_id = "controlled-engine"

    def _run(self, *arguments: str, timeout: float = 10) -> tuple[int, bytes]:
        self.calls.append(arguments)
        command = arguments[:2]
        if command == ("image", "inspect"):
            return 0, json.dumps(
                [{"Id": IMAGE, "Os": "linux", "Config": {"Volumes": None}}]
            ).encode()
        if command == ("volume", "inspect"):
            return 0, json.dumps([{"Driver": "local", "Options": None}]).encode()
        if command == ("container", "create"):
            self.exists = True
            workspace = next(
                arg.split("src=")[1].split(",")[0] for arg in arguments if "dst=/workspace" in arg
            )
            helper = str(
                Path(__file__).parents[1] / "src/ai_orchestrator/transport/_container_entry.py"
            )
            self.item = {
                "Id": CID,
                "Image": IMAGE,
                "Name": "/" + self.name,
                "Config": {
                    "Labels": {"ai-orchestrator.owner": self.token},
                    "User": f"{os.getuid()}:{os.getgid()}",
                    "Env": [arguments[i + 1] for i, arg in enumerate(arguments) if arg == "--env"],
                    "WorkingDir": "/workspace",
                    "Entrypoint": [self.guest_arguments[0]],
                    "Cmd": list(self.guest_arguments[1:]),
                },
                "HostConfig": {
                    "Privileged": False,
                    "PidMode": "",
                    "CgroupnsMode": "private",
                    "IpcMode": "private",
                    "Tmpfs": {
                        arguments[i + 1].partition(":")[0]: arguments[i + 1].partition(":")[2]
                        for i, arg in enumerate(arguments)
                        if arg == "--tmpfs"
                    },
                    "ReadonlyRootfs": True,
                    "CapDrop": ["ALL"],
                    "Init": True,
                    "RestartPolicy": {"Name": "no"},
                    "SecurityOpt": ["no-new-privileges=true"],
                    "PidsLimit": 256,
                    "Memory": 2 * 1024**3,
                    "NanoCpus": 2 * 10**9,
                    "NetworkMode": "bridge",
                },
                "Mounts": [
                    {"Type": "bind", "Source": workspace, "Destination": "/workspace", "RW": True},
                    {
                        "Type": "bind",
                        "Source": helper,
                        "Destination": "/opt/ai-orchestrator-entry.py",
                        "RW": False,
                    },
                ],
                "State": {"Running": False, "ExitCode": 0},
            }
            if self.settings.credential_volume:
                mounts = self.item["Mounts"]
                assert isinstance(mounts, list)
                mounts.append(
                    {
                        "Type": "volume",
                        "Name": self.settings.credential_volume,
                        "Destination": self.settings.credential_layout.directory,
                        "RW": True,
                    }
                )
            return (1 if self.fail_create else 0), CID.encode()
        if command == ("container", "inspect"):
            if self.foreign:
                value = json.loads(json.dumps(self.item))
                value["Config"]["Labels"]["ai-orchestrator.owner"] = "another-owner"
                return 0, json.dumps([value]).encode()
            return 0, json.dumps([self.item]).encode()
        if command == ("container", "ls"):
            return 0, CID.encode() if self.exists else b""
        if command == ("container", "rm"):
            self.exists = False
            return 0, CID.encode()
        return 0, b""


class ContainerTests(TestCase):
    def test_live_startup_guard_blocks_launch_and_does_not_block_cleanup_commands(self) -> None:
        scope = ContainerScope(
            Path(sys.executable),
            ContainerSettings(IMAGE, Path("/engine.sock")),
            self.root / "guarded",
        )
        cancel = threading.Event()
        cancel.set()
        scope.limit_launches(time.monotonic() - 1, cancel)
        with patch("ai_orchestrator.transport.container.subprocess.Popen") as launch:
            with self.assertRaises(ContainerError):
                scope._run("container", "create")
            launch.assert_not_called()
        self.assertTrue(scope.close())
        scope.prefix = (sys.executable, "-c", "pass")
        self.assertEqual(scope._run()[0], 0)

    def test_startup_deadline_bounds_engine_command_and_preserves_mutation_uncertainty(
        self,
    ) -> None:
        scope = ContainerScope(
            Path(sys.executable),
            ContainerSettings(IMAGE, Path("/engine.sock")),
            self.root / "deadline",
        )
        scope.prefix = (sys.executable, "-c", "import time; time.sleep(10)")
        scope.limit_launches(time.monotonic() + 0.05, threading.Event())
        started = time.monotonic()
        with self.assertRaises(ContainerError):
            scope._run("container", "create")
        self.assertLess(time.monotonic() - started, 2.5)
        self.assertTrue(scope._command_uncertain)
        self.assertFalse(scope.close())

    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.invocation = Invocation(Path("/usr/local/bin/codex"), ("--version",), self.workspace)

    def test_scope_requires_fixed_private_namespaces_and_removes_only_exact_owned_id(self) -> None:
        scope = SimulatedScope(self.root / "scope")
        with patch("os.getuid", return_value=501):
            invocation = scope.prepare(self.invocation)
        self.assertIn(CID, invocation.arguments)
        self.assertIn("--pull=never", scope.calls[1])
        self.assertTrue(scope.close())
        self.assertTrue(scope.close())
        removals = [call for call in scope.calls if call[:2] == ("container", "rm")]
        self.assertEqual(removals, [("container", "rm", "--force", CID)])
        self.assertEqual(json.loads(scope.journal.read_text())["state"], "removed")

    def test_foreign_owner_and_unavailable_engine_never_confirm_cleanup_or_kill(self) -> None:
        for mode in ("foreign", "unavailable"):
            scope = SimulatedScope(self.root / mode)
            with patch("os.getuid", return_value=501):
                scope.prepare(self.invocation)
            setattr(scope, mode, True)
            self.assertFalse(scope.close())
            self.assertFalse(any(call[:2] == ("container", "rm") for call in scope.calls))
            self.assertEqual(json.loads(scope.journal.read_text())["state"], "unresolved")

    def test_lost_create_reply_can_clean_only_its_live_token_bound_scope(self) -> None:
        scope = SimulatedScope(self.root / "scope")
        scope.fail_create = True
        with patch("os.getuid", return_value=501), self.assertRaises(ContainerError):
            scope.prepare(self.invocation)
        self.assertTrue(scope.close())
        with self.assertRaises(ContainerError):
            SimulatedScope(self.root / "scope")

    def test_invalid_image_and_unverified_linux_client_fail_before_submission(self) -> None:
        with self.assertRaises(ValueError):
            ContainerSettings("python:latest", Path("/engine.sock"))
        settings = ContainerSettings(IMAGE, Path("/engine.sock"))
        profile = ClientProfile(
            uuid4(),
            "codex-linux",
            Path(sys.executable).resolve(),
            (TESTED_VERSION,),
            OBSERVED_CAPABILITIES,
            SandboxMode.WORKSPACE_WRITE,
            container=settings,
        )
        with self.assertRaises(ConfigurationError):
            validate_linux_profile(profile, CodexRequirements(needs_write=True))
        self.assertEqual(codec.decode(ClientProfile, codec.encode(profile)), profile)
        legacy = json.loads(codec.encode(replace(profile, container=None)))
        del legacy["record"]["container"]
        self.assertIsNone(codec.decode(ClientProfile, json.dumps(legacy)).container)

    def test_engine_command_deadline_reaps_its_owned_cli_without_context_wait(self) -> None:
        scope = ContainerScope(
            Path(sys.executable),
            ContainerSettings(IMAGE, Path("/engine.sock")),
            self.root / "scope",
        )
        scope.prefix = (sys.executable, "-c", "import time; time.sleep(10)")
        before = time.monotonic()
        with self.assertRaises(ContainerError):
            scope._run(timeout=0.05)
        self.assertLess(time.monotonic() - before, 2.5)
        self.assertTrue(scope.close())

    def test_explicit_container_configuration_and_unknown_key_rejection(self) -> None:
        mapping = {
            "clients": [
                {
                    "id": str(uuid4()),
                    "name": "codex-linux",
                    "executable": sys.executable,
                    "tested_versions": ["unverified-linux-build"],
                    "sandbox": "workspace-write",
                    "container": {"image": IMAGE, "socket": "/engine.sock"},
                }
            ]
        }
        configured = AppConfig.from_mapping(mapping, base_dir=self.root)
        self.assertEqual(
            configured.clients[0].container, ContainerSettings(IMAGE, Path("/engine.sock"))
        )
        mapping["clients"][0]["container"]["privileged"] = True  # type: ignore[index]
        with self.assertRaises(ConfigurationError):
            AppConfig.from_mapping(mapping, base_dir=self.root)

    def test_claude_layout_is_explicit_and_legacy_records_keep_codex_layout(self) -> None:
        scope = SimulatedScope(self.root / "claude")
        scope.settings = replace(
            scope.settings,
            credential_volume="claude-login",
            credential_layout=CredentialLayout.CLAUDE,
        )
        with patch("os.getuid", return_value=501):
            scope.prepare(replace(self.invocation, executable=Path("/usr/local/bin/claude")))
        create = next(call for call in scope.calls if call[:2] == ("container", "create"))
        self.assertIn("CLAUDE_CONFIG_DIR=/home/agent/.claude", create)
        self.assertNotIn("CODEX_HOME=/home/agent/.codex", create)
        self.assertIn("type=volume,src=claude-login,dst=/home/agent/.claude", create)
        self.assertTrue(scope.close())
        profile = ClientProfile(
            uuid4(),
            "legacy",
            Path(sys.executable),
            (TESTED_VERSION,),
            OBSERVED_CAPABILITIES,
            SandboxMode.WORKSPACE_WRITE,
            container=ContainerSettings(IMAGE, Path("/engine.sock")),
        )
        legacy = json.loads(codec.encode(profile))
        del legacy["record"]["container"]["credential_layout"]
        decoded = codec.decode(ClientProfile, json.dumps(legacy))
        self.assertEqual(decoded, profile)
        self.assertEqual(
            codec.decode(ClientProfile, codec.encode(replace(profile, container=scope.settings))),
            replace(profile, container=scope.settings),
        )

    def test_engine_cannot_change_environment_cpu_or_credential_mount(self) -> None:
        class CorruptScope(SimulatedScope):
            mode: str

            def _run(self, *arguments: str, timeout: float = 10) -> tuple[int, bytes]:
                result = super()._run(*arguments, timeout=timeout)
                if arguments[:2] == ("container", "create"):
                    config, host, mounts = (
                        self.item[k] for k in ("Config", "HostConfig", "Mounts")
                    )
                    assert isinstance(config, dict) and isinstance(host, dict)
                    assert isinstance(mounts, list)
                    if self.mode == "environment":
                        config["Env"] = ["CLAUDE_CONFIG_DIR=/different"]
                    elif self.mode == "cpu":
                        host["NanoCpus"] = 1
                    elif self.mode == "tmpfs":
                        host["Tmpfs"] = {}
                    elif self.mode == "command":
                        config["Cmd"] = ["different"]
                    else:
                        mounts[-1]["Destination"] = "/home/agent/.codex"
                return result

        for mode in ("environment", "cpu", "mount", "tmpfs", "command"):
            scope = CorruptScope(self.root / mode)
            scope.mode = mode
            scope.settings = replace(
                scope.settings,
                credential_volume="claude-login",
                credential_layout=CredentialLayout.CLAUDE,
            )
            with patch("os.getuid", return_value=501), self.assertRaises(ContainerError):
                scope.prepare(self.invocation)
            self.assertFalse(any(call[:2] == ("container", "start") for call in scope.calls))
            self.assertTrue(scope.close())

    def test_unknown_credential_layout_and_codex_layout_substitution_fail_closed(self) -> None:
        with self.assertRaises(ValueError):
            ContainerSettings(IMAGE, Path("/engine.sock"), credential_layout="other")  # type: ignore[arg-type]
        profile = ClientProfile(
            uuid4(),
            "codex",
            Path(sys.executable),
            (TESTED_VERSION,),
            OBSERVED_CAPABILITIES,
            SandboxMode.WORKSPACE_WRITE,
            container=ContainerSettings(
                next(iter(VERIFIED_LINUX_IMAGES)),
                Path("/engine.sock"),
                nested_sandbox=True,
                credential_layout=CredentialLayout.CLAUDE,
            ),
        )
        with self.assertRaises(ConfigurationError):
            validate_linux_profile(profile, CodexRequirements())


@skipUnless(
    os.environ.get("AI_ORCHESTRATOR_CONTAINER_IMAGE"), "opt-in local container image required"
)
class NativeContainerTests(TestCase):
    @skipUnless(
        os.environ.get("AI_ORCHESTRATOR_CONTAINER_CLIENT_VERSION"),
        "opt-in candidate client version required",
    )
    def test_real_client_version_probe_is_owned_and_removed(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="ao-client-version-", dir=ENGINE_TMP)
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        workspace = root / "workspace"
        workspace.mkdir(mode=0o700)
        settings = ContainerSettings(
            os.environ["AI_ORCHESTRATOR_CONTAINER_IMAGE"],
            Path(os.environ["AI_ORCHESTRATOR_CONTAINER_SOCKET"]),
        )
        engine = shutil.which("docker")
        assert engine is not None
        scope = ContainerScope(Path(engine).resolve(), settings, root / "scope")
        try:
            scope.verify_version(os.environ["AI_ORCHESTRATOR_CONTAINER_CLIENT_VERSION"], workspace)
            record = json.loads((root / "scope/version-probe/scope.json").read_text())
            self.assertEqual(record["state"], "removed")
        finally:
            self.assertTrue(scope.close())

    @skipUnless(
        os.environ.get("AI_ORCHESTRATOR_CONTAINER_CLIENT_VERSION"),
        "opt-in candidate client required",
    )
    def test_inner_sandbox_launches_and_denies_a_write_allowed_by_outer_mount(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="ao-inner-sandbox-", dir=ENGINE_TMP)
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        workspace = root / "workspace"
        workspace.mkdir(mode=0o700)
        settings = ContainerSettings(
            os.environ["AI_ORCHESTRATOR_CONTAINER_IMAGE"],
            Path(os.environ["AI_ORCHESTRATOR_CONTAINER_SOCKET"]),
            nested_sandbox=True,
        )
        engine = shutil.which("docker")
        assert engine is not None
        scope = ContainerScope(Path(engine).resolve(), settings, root / "scope")
        code = (
            "from pathlib import Path; import errno;\n"
            "try:\n Path('/workspace/denied.txt').write_text('unexpected')\n"
            "except OSError as error:\n"
            " assert error.errno in (errno.EPERM, errno.EACCES, errno.EROFS)\n"
            " print('inner-write-denied',flush=True)\n"
            "else:\n raise AssertionError('inner sandbox allowed the write')"
        )
        try:
            invocation = scope.prepare(
                Invocation(
                    Path(settings.client_executable),
                    ("sandbox", "/usr/local/bin/python3", "-I", "-B", "-c", code),
                    workspace,
                )
            )
            command = tuple(
                arg
                for arg in invocation.arguments[len(scope.prefix) - 1 :]
                if arg != "--interactive"
            )
            result, output = scope._run(*command)
            self.assertEqual(result, 0, output.decode("utf-8", "replace"))
            self.assertEqual(output.strip(), b"inner-write-denied")
            self.assertFalse((workspace / "denied.txt").exists())
        finally:
            self.assertTrue(scope.close())

    def test_escaped_tools_die_after_client_and_attach_cli_death_without_harming_control(
        self,
    ) -> None:
        root = Path(tempfile.mkdtemp(prefix="ao-container-test-", dir=ENGINE_TMP))
        self.addCleanup(shutil.rmtree, root)
        workspace = root / "workspace"
        workspace.mkdir(mode=0o700)
        shutil.copyfile(
            Path(__file__).parent / "fixtures/container_tree.py", workspace / "fixture.py"
        )
        settings = ContainerSettings(
            os.environ["AI_ORCHESTRATOR_CONTAINER_IMAGE"],
            Path(os.environ["AI_ORCHESTRATOR_CONTAINER_SOCKET"]),
            "/usr/local/bin/python3",
        )
        engine = shutil.which("docker")
        assert engine is not None
        scope = ContainerScope(Path(engine).resolve(), settings, root / "scope")
        control = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(20)"])
        transport: PtyTransport | None = None
        control_workspace = root / "control-workspace"
        control_workspace.mkdir(mode=0o700)
        unrelated = ContainerScope(Path(engine).resolve(), settings, root / "unrelated-scope")
        try:
            unrelated.prepare(
                Invocation(
                    Path(settings.client_executable),
                    ("-I", "-B", "-c", "import time; time.sleep(15)"),
                    control_workspace,
                )
            )
            self.assertEqual(
                unrelated._run("container", "start", str(unrelated.container_id))[0], 0
            )
            invocation = scope.prepare(
                Invocation(
                    Path(settings.client_executable),
                    ("-I", "-B", "/workspace/fixture.py"),
                    workspace,
                )
            )
            transport = PtyTransport(
                PtyConfig.from_invocation(invocation, root / "output", timeout=15, grace=0.1)
            )
            transport.__enter__()
            deadline = time.monotonic() + 6
            while True:
                if time.monotonic() > deadline:
                    self.fail("container fixture did not publish complete readiness evidence")
                transport.pump(0.02)
                try:
                    identity = json.loads((workspace / "ready.json").read_text())
                    tool_line = (workspace / "heartbeat.txt").read_text().splitlines()[0].split()
                    if len(tool_line) == 3:
                        break
                except (FileNotFoundError, ValueError, IndexError):
                    continue
            self.assertNotEqual(int(tool_line[1]), identity["controller_group"])
            self.assertNotEqual(int(tool_line[2]), identity["controller_session"])
            (workspace / "kill-client").write_text("requested")
            while not (workspace / "client-killed").exists():
                if time.monotonic() > deadline:
                    self.fail("controlled client did not acknowledge forced death")
                transport.pump(0.02)
            before = (workspace / "heartbeat.txt").stat().st_size
            time.sleep(0.12)
            self.assertGreater((workspace / "heartbeat.txt").stat().st_size, before)
            # Anchor's private channel kills its live direct Docker CLI, not the container.
            os.write(transport.control_fd, b"K")
            for _ in range(100):
                transport.pump(0.01)
                if transport.returncode is not None:
                    break
            self.assertIsNotNone(transport.returncode)
            self.assertTrue(scope.close())
            after = (workspace / "heartbeat.txt").read_bytes()
            time.sleep(0.15)
            self.assertEqual((workspace / "heartbeat.txt").read_bytes(), after)
            self.assertIsNone(control.poll())
            other_state = unrelated._inspect(str(unrelated.container_id))["State"]
            assert isinstance(other_state, dict)
            self.assertTrue(other_state["Running"])
            self.assertLess(time.monotonic(), deadline + 4)  # Removal precedes self-expiry.
        finally:
            scope.close()
            unrelated.close()
            if transport is not None:
                transport.close()
            control.kill()
            control.wait(timeout=2)
            if transport is not None:
                self.assertIn(b"container-ready", (root / "output" / "raw.bin").read_bytes())
