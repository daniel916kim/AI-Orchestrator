"""Configuration parsing and policy selection without launching clients."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from ai_orchestrator.config import DEFAULT_LIMITS, AppConfig, ConfigurationError, load_config
from ai_orchestrator.domain.models import Capability, Support, UnsupportedCapability


class ConfigTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.client: dict[str, object] = {
            "id": str(uuid4()),
            "name": "fixture",
            "executable": "fixture-client",
            "tested_versions": ["fixture 1"],
            "sandbox": "workspace-write",
            "capabilities": {"completion": "supported", "live_input": "unsupported"},
        }

    def executable(self) -> Path:
        binary = self.root / "bin" / "fixture-client"
        binary.parent.mkdir()
        binary.write_text("fixture file; never executed")
        binary.chmod(0o700)
        return binary

    def test_explicit_adapter_kind_is_independent_of_profile_label(self) -> None:
        binary = self.executable()
        for kind in ("codex", "claude"):
            client = {**self.client, "adapter_kind": kind}
            config = AppConfig.from_mapping({"clients": [client]}, base_dir=self.root)
            profile = config.select_client("fixture", search_path=str(binary.parent))
            self.assertEqual(profile.adapter_kind, kind)
        with self.assertRaises(ConfigurationError):
            AppConfig.from_mapping(
                {"clients": [{**self.client, "adapter_kind": "unknown"}]}, base_dir=self.root
            )

    def test_defaults_do_not_read_user_configuration(self) -> None:
        with patch.object(Path, "open", side_effect=AssertionError("unexpected read")):
            config = load_config(base_dir=self.root)
        self.assertEqual(config.state_dir, self.root / ".ai-orchestrator")
        self.assertEqual(config.limits, DEFAULT_LIMITS)
        self.assertEqual(config.limits.max_sessions, 2)
        self.assertEqual(config.limits.active_seconds_per_task, 1800)
        self.assertEqual(config.limits.transcript_bytes_per_session, 100 * 1024 * 1024)
        self.assertEqual(config.clients, ())
        self.assertFalse(config.state_dir.exists())

    def test_explicit_toml_and_relative_paths(self) -> None:
        binary = self.executable()
        source = self.root / "orchestrator.toml"
        source.write_text(f'''state_dir = "state"
[limits]
max_sessions = 3
active_seconds_per_task = 60
transcript_bytes_per_session = 1024
[terminal]
rows = 30
columns = 100
[[clients]]
id = "{self.client["id"]}"
name = "fixture"
executable = "./bin/fixture-client"
tested_versions = ["fixture 1"]
sandbox = "workspace-write"
arguments = ["exec", "literal ; $(text)"]
[clients.capabilities]
completion = "supported"
''')
        config = load_config(source)
        profile = config.select_client("fixture")
        self.assertEqual(config.state_dir, self.root / "state")
        self.assertEqual(config.limits.max_sessions, 3)
        self.assertEqual(config.terminal.columns, 100)
        self.assertEqual(profile.executable, binary)
        self.assertEqual(profile.arguments, ("exec", "literal ; $(text)"))
        self.assertEqual(profile.capabilities.forced_cleanup, Support.UNKNOWN)

    def test_executable_resolution_occurs_at_selection(self) -> None:
        config = AppConfig.from_mapping({"clients": [self.client]}, base_dir=self.root)
        with self.assertRaises(ConfigurationError):
            config.select_client("fixture", search_path=str(self.root / "bin"))
        binary = self.executable()
        self.assertEqual(
            config.select_client("fixture", search_path=str(binary.parent)).executable, binary
        )
        binary.chmod(0o600)
        with self.assertRaises(ConfigurationError):
            config.select_client("fixture", search_path=str(binary.parent))

    def test_unknown_settings_and_invalid_limits_are_rejected(self) -> None:
        cases: tuple[dict[str, object], ...] = (
            {"api_key": "must-not-be-used"},
            {"state_dir": ""},
            {"clients": {}},
            {"limits": {"max_sessions": True}},
            {"limits": {"max_sessions": 0}},
            {"limits": {"active_seconds_per_task": float("nan")}},
            {"limits": {"active_seconds_per_task": 0}},
            {"limits": {"transcript_bytes_per_session": -1}},
            {"terminal": {"rows": 0}},
            {"terminal": {"columns": 65536}},
            {"terminal": {"columns": "80"}},
            {"limits": {"typo": 1}},
        )
        for case in cases:
            with self.subTest(case=case), self.assertRaises(ConfigurationError):
                AppConfig.from_mapping(case, base_dir=self.root)
        client_cases: tuple[dict[str, object], ...] = (
            {"sandbox": "danger-full-access"},
            {"api_key": "secret"},
            {"capabilities": {"completion": True}},
            {"tested_versions": []},
            {"arguments": "--flag"},
            {"id": "not-a-uuid"},
        )
        for changes in client_cases:
            with self.subTest(changes=changes), self.assertRaises(ConfigurationError):
                AppConfig.from_mapping({"clients": [self.client | changes]}, base_dir=self.root)
        with self.assertRaises(ConfigurationError):
            AppConfig.from_mapping({"clients": [self.client, self.client]}, base_dir=self.root)

    def test_required_policies_fail_closed(self) -> None:
        binary = self.executable()
        config = AppConfig.from_mapping({"clients": [self.client]}, base_dir=self.root)
        for required in ((Capability.LIVE_INPUT,), (Capability.FORCED_CLEANUP,)):
            with self.subTest(required=required), self.assertRaises(UnsupportedCapability):
                config.select_client("fixture", search_path=str(binary.parent), required=required)
        readonly = AppConfig.from_mapping(
            {"clients": [self.client | {"sandbox": "read-only"}]}, base_dir=self.root
        )
        with self.assertRaises(ConfigurationError):
            readonly.select_client("fixture", needs_write=True)
        never = AppConfig.from_mapping(
            {"clients": [self.client | {"approval_policy": "never"}]}, base_dir=self.root
        )
        with self.assertRaises(ConfigurationError):
            never.select_client("fixture", needs_approval=True)

    def test_invalid_toml_has_a_clear_error(self) -> None:
        path = self.root / "bad.toml"
        path.write_text("[invalid")
        with self.assertRaises(ConfigurationError):
            load_config(path)
