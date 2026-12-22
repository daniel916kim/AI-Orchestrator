"""Descriptor-based handoff reads reject mutable or unsafe producer evidence."""

import hashlib
import os
import tempfile
import unittest
from pathlib import Path

from ai_orchestrator.orchestration.handoffs import MAX_FILE_BYTES, verified_bytes


class HandoffFileTests(unittest.TestCase):
    def test_regular_bytes_tampering_types_and_containment(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "artifact"
            path.write_bytes(b"verified")
            digest = hashlib.sha256(b"verified").hexdigest()
            self.assertEqual(verified_bytes(root, "artifact", 8, digest), b"verified")
            for reference, size, expected in (
                ("../artifact", 8, digest),
                ("artifact", MAX_FILE_BYTES + 1, digest),
                ("artifact", 7, digest),
                ("artifact", 8, "0" * 64),
            ):
                with self.assertRaises((OSError, ValueError)):
                    verified_bytes(root, reference, size, expected)
            (root / "link").symlink_to(path)
            (root / "dirlink").symlink_to(root, target_is_directory=True)
            os.link(path, root / "alias")
            os.mkfifo(root / "fifo")
            for reference in ("link", "dirlink/artifact", "alias", "fifo"):
                with self.assertRaises((OSError, ValueError)):
                    verified_bytes(root, reference, 8, digest)
