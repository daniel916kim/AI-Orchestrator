"""Transcript fragments cannot swallow the following replay cursor."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch
from uuid import uuid4

from ai_orchestrator.attachment import present
from ai_orchestrator.domain.events import Event, EventScope, EventSource, OutputRecorded


class AttachmentPresentationTests(unittest.TestCase):
    def test_partial_json_output_preserves_separate_escaped_event_record(self) -> None:
        scope = EventScope(uuid4(), uuid4(), uuid4(), uuid4())
        relative = f"transcripts/{scope.session_id}/raw.bin"
        raw = b'{"type":"assistant","text":"partial\x1b[31m'
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            transcript = root / relative
            transcript.parent.mkdir(mode=0o700, parents=True)
            transcript.write_bytes(raw)
            transcript.chmod(0o600)
            store = MagicMock()
            store.db.paths.root = root
            store.db.paths.resolve.return_value = transcript
            session = store.sessions.get.return_value
            session.owner.run_id = scope.run_id
            session.owner.attempt_id = scope.attempt_id
            event = Event(
                scope,
                OutputRecorded(relative, 0, len(raw)),
                datetime.now(UTC),
                EventSource.ENGINE,
                7,
            )
            output = io.StringIO()
            with (
                redirect_stdout(output),
                patch("ai_orchestrator.attachment.client_identity", return_value=None),
            ):
                present(event, store)
        lines = output.getvalue().splitlines()
        self.assertEqual(len(lines), 2)
        self.assertNotIn("\x1b", output.getvalue())
        self.assertEqual(json.loads(lines[-1]), event.to_dict())
