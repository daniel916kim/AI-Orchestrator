"""Real-client probes require explicit opt-in and a separate client login."""

import io
import tempfile
from contextlib import redirect_stderr
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from scripts.probe_container_codex import main


class ContainerProbeTests(TestCase):
    def test_opt_in_is_required_before_configuration_or_scope_access(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        output = root / "not-created"
        with patch("scripts.probe_container_codex.ContainerScope") as scope:
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as result:
                main(["--config", str(root / "missing.toml"), "--output-dir", str(output)])
        self.assertEqual(result.exception.code, 2)
        scope.assert_not_called()
        self.assertFalse(output.exists())
