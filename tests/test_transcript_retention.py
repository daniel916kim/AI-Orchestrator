"""Rotation preserves logical evidence while bounding bytes, files and replay memory."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ai_orchestrator.transport._service_log import SERVICE_LOG_CAP, collect
from ai_orchestrator.transport.pty import PtyConfig, PtyTransport, safe_display
from ai_orchestrator.transport.transcripts import (
    Retention,
    manifest,
    read_complete,
    retention_snapshot,
    spans,
)


class TranscriptRetentionTests(unittest.TestCase):
    def test_continuous_rotation_bounds_representations_and_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            writer = Retention(root, 512)
            for _ in range(100):
                writer.append(b"hello\x1b\n", "hello\\x1b\n")
                saved = manifest(root)
                self.assertLessEqual(saved["retained_bytes"], 512)
                self.assertLessEqual(len(saved["segments"]), 16)
                content = [p for p in root.iterdir() if p.suffix in (".bin", ".txt")]
                self.assertLessEqual(sum(p.stat().st_size for p in content), 512)
            writer.close()
            replay = list(spans(root, 0, 700))
            self.assertIsNone(replay[0])
            self.assertTrue(b"".join(p for p in replay if p).endswith(b"hello\x1b\n"))
            self.assertEqual(retention_snapshot(root)["status"], "closed")

    def test_zero_and_tiny_caps_keep_explicit_gaps_and_newest_suffix(self) -> None:
        for cap in (0, 1, 2, 7, 100):
            with self.subTest(cap=cap), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary).resolve()
                writer = Retention(root, cap)
                writer.append(b"x" * 4096, "x" * 4096)
                writer.close()
                self.assertLessEqual(manifest(root)["retained_bytes"], cap)
                replay = list(spans(root, 0, 4096))
                self.assertIsNone(replay[0])
                self.assertEqual(sum(len(p) for p in replay if p), cap // 2)

    def test_live_parser_receives_all_output_after_rotation_and_disk_failure(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            observed = bytearray()
            config = PtyConfig(Path(sys.executable), (), root, root / "session", transcript_cap=20)
            transport = PtyTransport(config, on_output=observed.extend)
            transport.__enter__()
            try:
                transport._capture(b"abc")
                assert transport.retention is not None
                with patch.object(transport.retention, "commit", side_effect=OSError("disk full")):
                    transport._capture(b"x" * 4096)
                self.assertTrue(transport.capture_failed)
                # Pump a real process through capture after storage has failed.
                transport.send(b"print('parser-still-live')\n")
                for _ in range(100):
                    transport.pump(0.01)
                    if b"parser-still-live" in observed:
                        break
                self.assertIn(b"parser-still-live", observed)
            finally:
                transport.close()
            assert transport.owned_group is not None
            self.assertTrue(transport.owned_group.absent())

    def test_partial_write_and_eviction_crashes_report_incomplete(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            writer = Retention(root, 100)
            writer.append(b"abc", "abc")
            self.assertEqual(retention_snapshot(root)["status"], "open_or_interrupted")
            (root / "display.txt").write_bytes(b"a")
            self.assertEqual(retention_snapshot(root)["status"], "incomplete")
            (root / "raw.bin").unlink()
            self.assertEqual(list(spans(root, 0, 3)), [None])

    def test_legacy_and_hostile_manifests_and_symlinks(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            raw = root / "raw.bin"
            raw.write_bytes(b"legacy")
            raw.chmod(0o600)
            self.assertEqual(list(spans(root, 0, 6)), [b"legacy"])
            raw.unlink()
            raw.symlink_to("/etc/passwd")
            self.assertEqual(list(spans(root, 0, 6)), [None])
            saved = root / "retention.json"
            saved.write_text(json.dumps({"version": 1, "segments": [{"id": "../../foreign"}]}))
            saved.chmod(0o600)
            self.assertEqual(list(spans(root, 0, 6)), [None])

    def test_split_unicode_and_controls_preserve_display_state_across_segments(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            transport = PtyTransport(
                PtyConfig(Path(sys.executable), (), root, root / "session", transcript_cap=512)
            )
            transport.config.output_dir.mkdir(mode=0o700)
            transport.raw = open(transport.config.output_dir / "raw.bin", "wb")
            transport.display = open(transport.config.output_dir / "display.txt", "w")
            transport.retention = Retention(transport.config.output_dir, 512)
            try:
                for chunk in (b"a" * 20 + b"\xc3", b"\xa9\x1b[31m\r", b"z" * 20):
                    transport._capture(chunk)
                saved = manifest(transport.config.output_dir)
                display = b"".join(
                    (
                        transport.config.output_dir
                        / ("display.txt" if s["id"] == 0 else f"display-{s['id']}.txt")
                    ).read_bytes()
                    for s in saved["segments"]
                ).decode()
                self.assertIn("é\\x1b[31m\\r", display)
                self.assertEqual(safe_display(display), display)
            finally:
                transport.close()

    def test_auxiliary_metadata_is_bounded(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            transport = PtyTransport(PtyConfig(Path(sys.executable), (), root, root / "session"))
            for _ in range(10000):
                transport.event("terminal_resized", rows=24, columns=80)
            self.assertLessEqual(len(transport.events), 4096)
            self.assertLessEqual(transport.metadata_bytes, 1024 * 1024)
            transport.close()

    def test_probe_reads_all_segments_but_refuses_gaps_and_excess(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            writer = Retention(root, 200)
            for _ in range(3):
                writer.append(b"hello world", "hello world")
            writer.close()
            self.assertEqual(read_complete(root, 100), b"hello world" * 3)
            with self.assertRaises(ValueError):
                read_complete(root, 10)
            (root / "raw.bin").unlink()
            with self.assertRaises(ValueError):
                read_complete(root, 100)

    def test_service_log_drains_after_fixed_cap(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "service.log"
            fd = os.open(log, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
            try:
                with subprocess.Popen(
                    [sys.executable, "-c", "import os; os.write(1, b'x' * 2200000)"],
                    stdout=subprocess.PIPE,
                ) as process:
                    self.assertEqual(collect(process, fd), 0)
                self.assertEqual(log.stat().st_size, SERVICE_LOG_CAP)
            finally:
                os.close(fd)
