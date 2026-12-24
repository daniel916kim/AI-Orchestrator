"""Live Docker execution scopes independent of the attached CLI or client leader.

Live handles and separately verified abandoned scopes may remove exact containers.
Journals alone grant no authority. An unavailable/changed engine fails closed.
"""

import hashlib
import json
import os
import re
import selectors
import stat
import subprocess
import threading
import time
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.domain.models import ContainerSettings, CredentialLayout
from ai_orchestrator.orchestration.workspaces import write_private_json
from ai_orchestrator.storage.paths import private_directory, read_private_file, require_private

from .seccomp import nested_policy

MAX_REPLY = 4 * 1024 * 1024
ENVIRONMENT = (
    ("DOCKER_CONTEXT", ""),
    ("DOCKER_HOST", ""),
    ("DOCKER_TLS_VERIFY", ""),
    ("DOCKER_CERT_PATH", ""),
    ("DOCKER_API_VERSION", ""),
)


class ContainerError(RuntimeError):
    """Boundary could not be established or verified; never echo client output."""


class ContainerScope:
    def __init__(self, executable: Path, settings: ContainerSettings, directory: Path) -> None:
        self._initialize(executable, settings, directory)
        if self.journal.exists() or self.journal.is_symlink():
            raise ContainerError("existing scope evidence cannot be adopted or replaced")
        self._record("unallocated")

    def _initialize(self, executable: Path, settings: ContainerSettings, directory: Path) -> None:
        self.executable = executable
        self.settings = settings
        self.directory = directory
        private_directory(directory)
        config = directory / "docker-config"
        private_directory(config)
        self.prefix: tuple[str, ...] = (
            str(executable),
            "--config",
            str(config),
            "--host",
            f"unix://{settings.socket}",
        )
        self.token = uuid4().hex
        self.name = f"ai-orchestrator-{self.token}"
        self.engine_id: str | None = None
        self.container_id: str | None = None
        self.creation_attempted = False
        self.removed = False
        self.exit_code: int | None = None
        self.guest_arguments: tuple[str, ...] = ()
        self.seccomp: dict[str, object] | None = None
        self._probes: list[ContainerScope] = []
        self._command_uncertain = False
        self._failed_commands: list[subprocess.Popen[bytes]] = []
        self.journal = directory / "scope.json"
        self._workspace: Path | None = None
        self._launch_deadline: float | None = None
        self._cancel: threading.Event | None = None
        self._closing = False

    def limit_launches(self, deadline: float, cancel: threading.Event) -> None:
        """Bound live startup commands; cleanup keeps its independent deadlines."""
        self._launch_deadline = deadline
        self._cancel = cancel

    def _command_deadline(self, timeout: float) -> float:
        deadline = time.monotonic() + timeout
        if not self._closing:
            if self._cancel is not None and self._cancel.is_set():
                raise ContainerError("container startup cancelled")
            if self._launch_deadline is not None:
                deadline = min(deadline, self._launch_deadline)
        if deadline <= time.monotonic():
            raise ContainerError("container engine command timed out")
        return deadline

    def _record(self, state: str) -> None:
        write_private_json(
            self.journal,
            {
                "version": 2,
                "directory": str(self.directory.resolve()),
                "workspace": str(self._workspace) if self._workspace else None,
                "socket": str(self.settings.socket),
                "credential_volume": self.settings.credential_volume,
                "nested_sandbox": self.settings.nested_sandbox,
                "state": state,
                "name": self.name,
                "token": self.token,
                "engine_id": self.engine_id,
                "container_id": self.container_id,
                "image": self.settings.image,
                "credential_layout": self.settings.credential_layout.value,
                "exit_code": self.exit_code,
                "guest_arguments": self.guest_arguments,
                "command_cleanup_uncertain": self._command_uncertain,
                "seccomp_sha256": (
                    hashlib.sha256(json.dumps(self.seccomp, sort_keys=True).encode()).hexdigest()
                    if self.seccomp is not None
                    else None
                ),
            },
        )

    def _run(self, *arguments: str, timeout: float = 10) -> tuple[int, bytes]:
        deadline = self._command_deadline(timeout)
        environment = {
            key: value for key, value in os.environ.items() if not key.startswith("DOCKER_")
        }
        process = subprocess.Popen(
            (*self.prefix, *arguments),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=environment,
            umask=0o077,
        )
        assert process.stdout is not None
        selector: selectors.BaseSelector | None = None
        try:
            selector = selectors.DefaultSelector()
            output = bytearray()
            os.set_blocking(process.stdout.fileno(), False)
            selector.register(process.stdout, selectors.EVENT_READ)
            while selector.get_map():
                if not self._closing and self._cancel is not None and self._cancel.is_set():
                    raise ContainerError("container startup cancelled")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ContainerError("container engine command timed out")
                for _, _ in selector.select(min(remaining, 0.1)):
                    chunk = os.read(process.stdout.fileno(), 65536)
                    if not chunk:
                        selector.unregister(process.stdout)
                        break
                    output.extend(chunk)
                    if len(output) > MAX_REPLY:
                        raise ContainerError("container engine reply exceeded limit")
            while process.poll() is None:
                if not self._closing and self._cancel is not None and self._cancel.is_set():
                    raise ContainerError("container startup cancelled")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ContainerError("container engine command timed out")
                try:
                    process.wait(timeout=min(0.1, remaining))
                except subprocess.TimeoutExpired:
                    pass
            return process.returncode, bytes(output)
        except BaseException:
            if arguments[:2] in (("container", "create"), ("container", "start")):
                self._command_uncertain = True  # A daemon mutation can finish after CLI death.
            try:
                process.kill()  # This live, unreaped engine CLI only; never a container PID.
                process.wait(timeout=2)
            except (OSError, subprocess.SubprocessError):
                self._command_uncertain = True
                self._failed_commands.append(process)
            raise
        finally:
            process.stdout.close()
            if selector is not None:
                selector.close()

    def _engine(self) -> None:
        info = self.settings.socket.stat()
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid not in (0, os.getuid()):
            raise ContainerError("engine endpoint is not a trusted local socket")
        code, raw = self._run(
            "info", "--format", "{{json .ID}} {{json .OSType}} {{json .CgroupVersion}}"
        )
        if code:
            raise ContainerError("local container engine is unavailable")
        try:
            # Docker's three JSON strings contain no spaces in these fields.
            values = [json.loads(part) for part in raw.decode().strip().split()]
        except (ValueError, UnicodeError) as error:
            raise ContainerError("invalid engine identity reply") from error
        if (
            len(values) != 3
            or not isinstance(values[0], str)
            or not values[0]
            or values[1:] != ["linux", "2"]
        ):
            raise ContainerError("Linux cgroup v2 engine is required")
        if self.engine_id is not None and values[0] != self.engine_id:
            raise ContainerError("container engine identity changed")
        self.engine_id = values[0]

    def _inspect(self, identity: str) -> dict[str, object]:
        code, raw = self._run("container", "inspect", identity)
        if code:
            raise ContainerError("owned container cannot be inspected")
        try:
            values = json.loads(raw)
            item = values[0]
            config = item["Config"]
            if (
                len(values) != 1
                or config["Labels"].get("ai-orchestrator.owner") != self.token
                or item["Image"] != self.settings.image
                or item["Name"] != "/" + self.name
                or not re.fullmatch(r"[0-9a-f]{64}", item["Id"])
            ):
                raise ValueError()
            if self.container_id is not None and item["Id"] != self.container_id:
                raise ValueError()
            self.container_id = item["Id"]
            return dict(item)
        except (ValueError, KeyError, IndexError, TypeError, AttributeError) as error:
            raise ContainerError("container ownership could not be verified") from error

    def prepare(self, invocation: Invocation) -> Invocation:
        if self.creation_attempted:
            raise ContainerError("a scope can launch only once")
        self._engine()
        code, raw = self._run("image", "inspect", self.settings.image)
        try:
            image = json.loads(raw)[0]
            if (
                code
                or image["Id"] != self.settings.image
                or image["Os"] != "linux"
                or image["Config"].get("Volumes")
            ):
                raise ValueError()
        except (ValueError, KeyError, IndexError, TypeError, AttributeError) as error:
            raise ContainerError(
                "pinned Linux image is unavailable or declares implicit volumes"
            ) from error
        if not invocation.cwd.is_absolute() or "," in str(invocation.cwd):
            raise ContainerError("invalid workspace mount")
        if os.getuid() == 0:
            raise ContainerError("container execution requires an unprivileged host owner")
        helper = Path(__file__).with_name("_container_entry.py").resolve()
        if "," in str(helper):
            raise ContainerError("invalid guest helper mount")
        tmpfs = {
            "/tmp": "rw,nosuid,nodev,size=268435456,mode=1777",
            "/home/agent": (
                f"rw,nosuid,nodev,size=268435456,mode=0700,uid={os.getuid()},gid={os.getgid()}"
            ),
        }
        arguments = [
            "container",
            "create",
            "--pull=never",
            "--name",
            self.name,
            "--cidfile",
            str(self.directory / "container.id"),
            "--label",
            f"ai-orchestrator.owner={self.token}",
            "--init",
            "--interactive",
            "--tty",
            "--cgroupns=private",
            "--ipc=private",
            "--cap-drop=ALL",
            "--security-opt",
            "no-new-privileges=true",
            "--read-only",
            "--restart=no",
            "--network=bridge",
            "--pids-limit=256",
            "--memory=2g",
            "--cpus=2",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--tmpfs",
            f"/tmp:{tmpfs['/tmp']}",
            "--tmpfs",
            f"/home/agent:{tmpfs['/home/agent']}",
            "--workdir",
            "/workspace",
            "--env",
            "HOME=/home/agent",
            "--env",
            "TERM=dumb",
            "--env",
            f"LINES={invocation.size.rows}",
            "--env",
            f"COLUMNS={invocation.size.columns}",
            "--mount",
            f"type=bind,src={invocation.cwd.resolve()},dst=/workspace",
            "--mount",
            f"type=bind,src={helper},dst=/opt/ai-orchestrator-entry.py,readonly",
        ]
        client_environment = (
            ("CODEX_HOME=/home/agent/.codex",)
            if self.settings.credential_layout is CredentialLayout.CODEX
            else (
                "CLAUDE_CONFIG_DIR=/home/agent/.claude",
                "DISABLE_AUTOUPDATER=1",
                "DISABLE_TELEMETRY=1",
            )
        )
        for entry in client_environment:
            arguments.extend(("--env", entry))
        if self.settings.nested_sandbox:
            self.seccomp = nested_policy()
            policy_path = self.directory / "nested-seccomp.json"
            write_private_json(policy_path, self.seccomp)
            arguments.extend(("--security-opt", f"seccomp={policy_path}"))
        if self.settings.credential_volume:
            code, raw = self._run("volume", "inspect", self.settings.credential_volume)
            try:
                volume = json.loads(raw)[0]
                if code or volume["Driver"] != "local" or volume.get("Options"):
                    raise ValueError()
            except (ValueError, KeyError, IndexError, TypeError, AttributeError) as error:
                raise ContainerError(
                    "explicit credential volume must exist without driver options"
                ) from error
            arguments.extend(
                (
                    "--mount",
                    f"type=volume,src={self.settings.credential_volume},"
                    f"dst={self.settings.credential_layout.directory}",
                )
            )
        self.guest_arguments = (
            self.settings.python_executable,
            "-I",
            "-B",
            "/opt/ai-orchestrator-entry.py",
            str(invocation.size.rows),
            str(invocation.size.columns),
            str(invocation.executable),
            *invocation.arguments,
        )
        arguments.extend(
            (
                "--entrypoint",
                self.guest_arguments[0],
                self.settings.image,
                *self.guest_arguments[1:],
            )
        )
        self._workspace = invocation.cwd.resolve()
        self.creation_attempted = True
        self._record("creating")  # No workload can start until identity/constraints are verified.
        code, _ = self._run(*arguments)
        if code:
            raise ContainerError(
                "container creation failed; cleanup must reconcile this live scope"
            )
        item = self._inspect(self.name)
        self._verify_boundary(item, invocation.cwd)
        self._record("created")
        return Invocation(
            self.executable,
            (
                *self.prefix[1:],
                "container",
                "start",
                "--attach",
                "--interactive",
                str(self.container_id),
            ),
            invocation.cwd,
            invocation.size,
            environment=ENVIRONMENT,
        )

    def _verify_boundary(self, item: dict[str, object], workspace: Path) -> None:
        helper = Path(__file__).with_name("_container_entry.py").resolve()
        tmpfs = {
            "/tmp": "rw,nosuid,nodev,size=268435456,mode=1777",
            "/home/agent": (
                f"rw,nosuid,nodev,size=268435456,mode=0700,uid={os.getuid()},gid={os.getgid()}"
            ),
        }
        client_environment = (
            ("CODEX_HOME=/home/agent/.codex",)
            if self.settings.credential_layout is CredentialLayout.CODEX
            else (
                "CLAUDE_CONFIG_DIR=/home/agent/.claude",
                "DISABLE_AUTOUPDATER=1",
                "DISABLE_TELEMETRY=1",
            )
        )
        host = item["HostConfig"]
        config = item["Config"]
        assert isinstance(host, dict) and isinstance(config, dict)
        mounts = item["Mounts"]
        assert isinstance(mounts, list)
        if (
            host["Privileged"]
            or host["PidMode"]
            or host["CgroupnsMode"] != "private"
            or host["IpcMode"] != "private"
            or not host["ReadonlyRootfs"]
            or host["CapDrop"] != ["ALL"]
            or not host["Init"]
            or host["RestartPolicy"]["Name"] != "no"
            or "no-new-privileges=true" not in host["SecurityOpt"]
            or config["User"] != f"{os.getuid()}:{os.getgid()}"
            or host["PidsLimit"] != 256
            or host["Memory"] != 2 * 1024**3
            or host["NanoCpus"] != 2 * 10**9
            or host["NetworkMode"] != "bridge"
            or host["Tmpfs"] != tmpfs
            or config["WorkingDir"] != "/workspace"
            or config["Entrypoint"] != [self.guest_arguments[0]]
            or config["Cmd"] != list(self.guest_arguments[1:])
            or len(mounts) != 2 + bool(self.settings.credential_volume)
        ):
            raise ContainerError("engine did not establish the required execution boundary")
        environment = config.get("Env", [])
        required_environment = ("HOME=/home/agent", "TERM=dumb", *client_environment)
        if not isinstance(environment, list) or any(
            [
                value
                for value in environment
                if isinstance(value, str) and value.partition("=")[0] == entry.partition("=")[0]
            ]
            != [entry]
            for entry in required_environment
        ):
            raise ContainerError("engine changed the required client environment")
        if self.seccomp is not None:
            actual = [
                item.partition("=")[2]
                for item in host["SecurityOpt"]
                if item.startswith("seccomp=")
            ]
            if len(actual) != 1 or json.loads(actual[0]) != self.seccomp:
                raise ContainerError("engine syscall filter differs from the reviewed profile")
        expected = {
            "/workspace": (str(workspace.resolve()), True),
            "/opt/ai-orchestrator-entry.py": (str(helper), False),
        }
        bindings = [mount for mount in mounts if mount["Type"] == "bind"]
        if len(bindings) != 2 or any(
            (mount["Source"], mount["RW"]) != expected.get(mount["Destination"])
            for mount in bindings
        ):
            raise ContainerError("unexpected host mount in execution scope")
        volumes = [mount for mount in mounts if mount["Type"] == "volume"]
        if self.settings.credential_volume and (
            len(volumes) != 1
            or volumes[0]["Name"] != self.settings.credential_volume
            or volumes[0]["Destination"] != self.settings.credential_layout.directory
            or volumes[0]["RW"] is not True
        ):
            raise ContainerError("unexpected credential mount")

    def verify_version(self, expected: str, workspace: Path) -> None:
        probe = ContainerScope(self.executable, self.settings, self.directory / "version-probe")
        if self._launch_deadline is not None and self._cancel is not None:
            probe.limit_launches(self._launch_deadline, self._cancel)
        self._probes.append(probe)
        try:
            invocation = probe.prepare(
                Invocation(Path(self.settings.client_executable), ("--version",), workspace)
            )
            command = tuple(
                arg
                for arg in invocation.arguments[len(probe.prefix) - 1 :]
                if arg != "--interactive"
            )
            code, raw = probe._run(*command, timeout=10)
            if code or raw.decode("utf-8").strip() != expected:
                raise ContainerError("Linux client version does not match recorded compatibility")
        finally:
            if not probe.close():
                raise ContainerError("version probe cleanup is unresolved")

    def close(self) -> bool:
        self._closing = True
        if self.removed:
            return True
        if not all(probe.close() for probe in self._probes):
            return False
        if not self.creation_attempted:
            if self._command_uncertain:
                self._record("unresolved")
                return False
            self.removed = True
            self._record("unallocated")
            return True
        try:
            self._engine()
            # Discovery is permitted only for creation attempted by this live object.
            if self.container_id is None:
                code, raw = self._run(
                    "container",
                    "ls",
                    "--all",
                    "--no-trunc",
                    "--filter",
                    f"name=^/{self.name}$",
                    "--format",
                    "{{.ID}}",
                )
                if code:
                    raise ContainerError("creation outcome is unknown")
                if not raw.strip():
                    if self._command_uncertain:
                        raise ContainerError("engine command cleanup remains unresolved")
                    self.removed = True
                    self._record("removed")
                    return True
                self._inspect(self.name)
            assert self.container_id is not None
            item = self._inspect(self.container_id)
            state = item["State"]
            assert isinstance(state, dict)
            if not state["Running"]:
                self.exit_code = int(str(state["ExitCode"]))
            else:
                self._run("container", "stop", "--time", "1", self.container_id, timeout=5)
                stopped = self._inspect(self.container_id)["State"]
                if isinstance(stopped, dict) and not stopped["Running"]:
                    self.exit_code = int(str(stopped["ExitCode"]))
            self._run("container", "rm", "--force", self.container_id, timeout=5)
            self._engine()
            code, raw = self._run(
                "container",
                "ls",
                "--all",
                "--no-trunc",
                "--filter",
                f"id={self.container_id}",
                "--format",
                "{{.ID}}",
            )
            if code or raw.strip() or self._command_uncertain:
                raise ContainerError("container removal or engine-command cleanup is unverified")
            self.removed = True
            self._record("removed")
            return True
        except (OSError, ValueError, ContainerError, subprocess.SubprocessError):
            self._record("unresolved")
            return False


class AbandonedContainerScope(ContainerScope):
    """Verified cleanup only; never start, attach, or execute journal arguments.

    The caller supplies a database-bound workspace and currently registered settings,
    holds exclusive supervisor ownership, and persists cleanup intent before close().
    Legacy journals lack these bindings and require independent resolution.
    """

    def __init__(
        self,
        executable: Path,
        settings: ContainerSettings,
        directory: Path,
        workspace: Path,
        *,
        state_dir: Path,
        expected_digest: str,
        saved_container_id: str | None = None,
    ) -> None:
        relative = directory.relative_to(state_dir)
        if (
            len(relative.parts) < 2
            or relative.parts[0] != "containers"
            or any(part != "version-probe" for part in relative.parts[2:])
            or not workspace.is_relative_to(state_dir / "runs")
        ):
            raise ContainerError("scope is outside its registered state bindings")
        for target in (directory, workspace):
            for parent in reversed(target.relative_to(state_dir).parents):
                require_private(state_dir / parent, directory=True)
            require_private(target, directory=True)
        require_private(directory / "docker-config", directory=True)
        raw = read_private_file(state_dir, directory / "scope.json")
        if len(raw) > 65536 or hashlib.sha256(raw).hexdigest() != expected_digest:
            raise ContainerError("scope journal changed after inventory")
        try:
            value = json.loads(raw)
            token = value["token"]
            identity = value["container_id"]
            arguments = value["guest_arguments"]
            if (
                value["version"] != 2
                or value["directory"] != str(directory)
                or value["workspace"] not in (str(workspace), None)
                or value["socket"] != str(settings.socket)
                or value["image"] != settings.image
                or value["credential_layout"] != settings.credential_layout.value
                or value["credential_volume"] != settings.credential_volume
                or value["nested_sandbox"] is not settings.nested_sandbox
                or value["command_cleanup_uncertain"] is not False
                or not isinstance(token, str)
                or not re.fullmatch(r"[0-9a-f]{32}", token)
                or value["name"] != f"ai-orchestrator-{token}"
                or (identity is not None and not re.fullmatch(r"[0-9a-f]{64}", identity))
                or value["state"]
                not in {"unallocated", "creating", "created", "removed", "unresolved"}
                or not isinstance(arguments, list)
                or not all(isinstance(arg, str) for arg in arguments)
            ):
                raise ValueError()
            if saved_container_id is not None:
                if not re.fullmatch(r"[0-9a-f]{64}", saved_container_id) or (
                    identity is not None and identity != saved_container_id
                ):
                    raise ValueError()
                identity = saved_container_id
            allocated = value["state"] != "unallocated"
            if allocated and (
                not isinstance(value["engine_id"], str)
                or not value["engine_id"]
                or value["workspace"] != str(workspace)
                or len(arguments) < 7
                or arguments[:4]
                != [settings.python_executable, "-I", "-B", "/opt/ai-orchestrator-entry.py"]
                or any(not arg.isdigit() or not 1 <= int(arg) <= 65535 for arg in arguments[4:6])
                or arguments[6] != settings.client_executable
            ):
                raise ValueError()
            if not allocated and (identity is not None or arguments):
                raise ValueError()
            policy = nested_policy() if settings.nested_sandbox else None
            digest = (
                hashlib.sha256(json.dumps(policy, sort_keys=True).encode()).hexdigest()
                if policy is not None
                else None
            )
            if value["seccomp_sha256"] != digest and allocated:
                raise ValueError()
        except (ValueError, KeyError, TypeError, RecursionError) as error:
            raise ContainerError("abandoned scope evidence is invalid or incompatible") from error
        self._initialize(executable, settings, directory)
        self.token, self.name = token, value["name"]
        self.engine_id, self.container_id = value["engine_id"], identity
        self.creation_attempted = allocated
        self._workspace = workspace
        self.guest_arguments = tuple(arguments)
        self.seccomp = policy
        self.journal_digest = expected_digest
        self.state_dir = state_dir

    def _record(self, state: str) -> None:
        # Preserve the crash journal byte-for-byte. The recovery repository records
        # intent and completion, including a crash after removal and before commit.
        pass

    def _lookup(self, identity: str, *, by_name: bool = False) -> list[str]:
        code, raw = self._run(
            "container",
            "ls",
            "--all",
            "--no-trunc",
            "--filter",
            f"name=^/{identity}$" if by_name else f"id={identity}",
            "--format",
            "{{.ID}}",
        )
        values = raw.decode("ascii").splitlines()
        if code or len(values) > 1 or any(not re.fullmatch(r"[0-9a-f]{64}", v) for v in values):
            raise ContainerError("scope lookup is unavailable or contradictory")
        if values and not by_name and values != [identity]:
            raise ContainerError("engine returned a different immutable identity")
        return values

    def _verified(self) -> dict[str, object]:
        self._engine()
        try:
            item = self._inspect(str(self.container_id))
            assert self._workspace is not None
            self._verify_boundary(item, self._workspace)
            return item
        except (ValueError, KeyError, TypeError, AttributeError, AssertionError) as error:
            raise ContainerError("abandoned container constraints differ") from error

    def prepare(self, invocation: Invocation) -> Invocation:
        raise ContainerError("abandoned scopes cannot launch or adopt execution")

    def verify_version(self, expected: str, workspace: Path) -> None:
        raise ContainerError("abandoned scopes cannot launch probes")

    def discover(self) -> bool:
        """Read and validate a target before the owner durably saves its immutable ID.

        An absent name with no saved ID cannot rule out a still pending create.
        Keep that hold instead of certifying a momentary empty lookup as cleanup.
        """
        if not self.creation_attempted:
            return False
        self._engine()
        found = self._lookup(self.name, by_name=True)
        if self.container_id is None and found:
            self.container_id = found[0]
        if self.container_id is None:
            raise ContainerError("partial creation has no verified immutable identity")
        if found and found != [self.container_id]:
            raise ContainerError("scope name was reused")
        present = self._lookup(self.container_id)
        if bool(found) != bool(present):
            raise ContainerError("scope observations contradict each other")
        if present:
            self._verified()
        return bool(present)

    def close(self) -> bool:
        if self.removed:
            return True
        try:
            raw = read_private_file(self.state_dir, self.journal)
            if hashlib.sha256(raw).hexdigest() != self.journal_digest:
                raise ContainerError("scope journal changed before cleanup")
            if not self.creation_attempted:
                self.removed = True
                return True
            if self.discover():
                assert self.container_id is not None
                item = self._verified()
                state = item["State"]
                if not isinstance(state, dict) or not isinstance(state.get("Running"), bool):
                    raise ContainerError("invalid container state")
                if state["Running"]:
                    if self._run("container", "stop", "--time", "1", self.container_id, timeout=5)[
                        0
                    ]:
                        raise ContainerError("scope stop is unconfirmed")
                self._verified()  # Recheck engine, ID, labels and constraints before removal.
                if self._run("container", "rm", "--force", self.container_id, timeout=5)[0]:
                    raise ContainerError("scope removal is unconfirmed")
            self._engine()
            if (
                self._lookup(self.name, by_name=True)
                or (self.container_id and self._lookup(self.container_id))
                or self._command_uncertain
            ):
                raise ContainerError("scope absence is unconfirmed")
            self.removed = True
            return True
        except (
            OSError,
            ValueError,
            AssertionError,
            KeyError,
            TypeError,
            ContainerError,
            subprocess.SubprocessError,
        ):
            return False
