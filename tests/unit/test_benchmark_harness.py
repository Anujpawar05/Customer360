"""Unit tests for the external benchmark measurement harness."""
import csv
import ctypes.wintypes as wintypes
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

from src.ingestion.config import CONTRACT_VERSION
from src.ingestion.web_manifest import build_web_manifest
from src.ingestion.web_reader import EXPECTED_HEADER
from src.ingestion.web_serializer import QUARANTINE_FIELDS, RAW_FIELDS
from src.utils.lineage import web_batch_id
from src.utils.storage import fingerprint, write_gzip_csv
from src.validation.benchmark_harness import (
    _get_kernel32,
    _run_monitored_subprocess,
    _win32_counters_from_handle,
    compare_snapshots,
    estimate_required_disk_bytes,
    measure_input_prefix_bytes,
    resolve_session_dir,
    run_benchmark_session,
    snapshot_directory,
)


class TestBenchmarkHarness(unittest.TestCase):

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.source = self.root / "2019-Oct.csv"
        self.canonical = self.root / "local_staging"
        self.canonical.mkdir()
        (self.canonical / "sentinel.txt").write_text("protected", encoding="utf-8")

        header = ",".join(EXPECTED_HEADER) + "\n"
        row = (
            "2019-10-01 12:00:00 UTC,view,1000978,2053013552226107603,"
            "electronics,test_brand,199.99,33869381,\n"
        )
        self.source.write_bytes((header + row + row).encode("utf-8"))
        self.source_sha = fingerprint(self.source)

    def _emit_staged_web_output(self, run_dir, limit):
        batch_id = web_batch_id(self.source_sha, 1, limit, CONTRACT_VERSION)
        raw_rel = f"raw/web/{batch_id}/records.csv.gz"
        q_rel = f"quarantine/web/{batch_id}/records.csv.gz"
        rows = [{field: "1" for field in RAW_FIELDS} for _ in range(limit)]
        raw = write_gzip_csv(run_dir / raw_rel, RAW_FIELDS, rows)
        quarantine = write_gzip_csv(run_dir / q_rel, QUARANTINE_FIELDS, [])
        raw["filename"] = "records.csv.gz"
        quarantine["filename"] = "records.csv.gz"
        manifest = build_web_manifest(self.source_sha, 1, limit, raw, quarantine)
        mpath = run_dir / "manifests" / "web" / f"{batch_id}.json"
        mpath.parent.mkdir(parents=True, exist_ok=True)
        mpath.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        return manifest

    def test_measure_input_prefix_bytes_exact(self):
        one_row = measure_input_prefix_bytes(self.source, 1)
        two_rows = measure_input_prefix_bytes(self.source, 2)
        self.assertGreater(two_rows, one_row)
        self.assertEqual(two_rows, self.source.stat().st_size)

    def test_snapshot_guard_rejects_canonical_staging_and_reserved_dirs(self):
        bench_root = self.root / "benchmarks"
        (bench_root / "existing").mkdir(parents=True)
        (bench_root / "existing" / "artifact.txt").write_text("keep", encoding="utf-8")

        for bad_dir in (
            self.canonical,
            self.root / "outside",
            bench_root,
            bench_root / "10m",
            bench_root / "10m" / "nested",
            bench_root / "existing",
        ):
            with self.subTest(bad_dir=bad_dir), self.assertRaises(ValueError):
                run_benchmark_session(
                    limits=(1,),
                    session_dir=bad_dir,
                    source_path=self.source,
                    canonical_staging=self.canonical,
                    project_root=self.root,
                )

    def test_symlink_or_unignored_escape_rejected(self):
        escaped = self.root / "benchmarks" / "link_escape"
        real_resolve = Path.resolve

        def fake_resolve(path_self, strict=False):
            if path_self == escaped:
                return self.root / "tracked_escape"
            return real_resolve(path_self, strict=strict)

        with patch.object(Path, "resolve", fake_resolve), self.assertRaises(ValueError):
            resolve_session_dir(escaped, self.source, self.canonical, project_root=self.root)

        git_dir = self.root / ".git"
        git_dir.mkdir()
        target = self.root / "benchmarks" / "session_ok"
        with patch("src.validation.benchmark_harness.subprocess.run") as mocked_git:
            mocked_git.return_value = MagicMock(returncode=1)
            with self.assertRaisesRegex(ValueError, "not Git-ignored"):
                resolve_session_dir(target, self.source, self.canonical, project_root=self.root)

    def test_insufficient_disk_space_rejected_before_launch(self):
        session_dir = self.root / "benchmarks" / "session_disk"
        tiny_usage = MagicMock(free=1024)
        with patch("src.validation.benchmark_harness.shutil.disk_usage", return_value=tiny_usage), \
                patch("src.validation.benchmark_harness._run_monitored_subprocess") as mocked_subproc:
            with self.assertRaisesRegex(RuntimeError, "Insufficient disk space"):
                run_benchmark_session(
                    limits=(10_000,),
                    session_dir=session_dir,
                    source_path=self.source,
                    canonical_staging=self.canonical,
                    project_root=self.root,
                )
            mocked_subproc.assert_not_called()

        est = estimate_required_disk_bytes((10_000, 100_000))
        self.assertFalse(est["is_guaranteed_upper_bound"])
        self.assertGreater(est["estimated_required_bytes"], est["estimated_committed_bytes"])

    def test_native_ctypes_signatures_and_unavailable_fallback(self):
        if os.name == "nt":
            k32 = _get_kernel32()
            self.assertIsNotNone(k32)
            for fn_name in (
                "GetProcessTimes",
                "K32GetProcessMemoryInfo",
                "GetProcessIoCounters",
                "GlobalMemoryStatusEx",
            ):
                fn = getattr(k32, fn_name)
                self.assertIs(fn.restype, wintypes.BOOL)
                self.assertTrue(fn.argtypes)
            self.assertIs(k32.GetProcessTimes.argtypes[0], wintypes.HANDLE)
            self.assertIs(k32.K32GetProcessMemoryInfo.argtypes[0], wintypes.HANDLE)
            self.assertIs(k32.GetProcessIoCounters.argtypes[0], wintypes.HANDLE)
            self.assertIsNone(_win32_counters_from_handle("not-a-handle"))

        with patch("src.validation.benchmark_harness._get_kernel32", return_value=None):
            self.assertIsNone(_win32_counters_from_handle(123))

    def test_interruption_terminates_child_and_preserves_reconciliation(self):
        fake_proc = MagicMock()
        fake_proc.pid = 99999
        fake_proc.poll.return_value = None
        fake_proc.wait.side_effect = [KeyboardInterrupt(), 0]

        log_path = self.root / "logs" / "interrupt.log"
        with patch("src.validation.benchmark_harness.subprocess.Popen", return_value=fake_proc), \
                patch("src.validation.benchmark_harness.psutil", None):
            with self.assertRaises(KeyboardInterrupt):
                _run_monitored_subprocess(["python", "-V"], self.root, log_path)

        fake_proc.terminate.assert_called_once()
        fake_proc.kill.assert_not_called()
        self.assertTrue(log_path.is_file())

    def test_interruption_kill_fallback_when_terminate_times_out(self):
        fake_proc = MagicMock()
        fake_proc.pid = 99998
        fake_proc.poll.return_value = None
        fake_proc.wait.side_effect = [
            KeyboardInterrupt(),
            subprocess.TimeoutExpired(cmd=["python"], timeout=5),
            0,
        ]

        log_path = self.root / "logs" / "kill_fallback.log"
        with patch("src.validation.benchmark_harness.subprocess.Popen", return_value=fake_proc), \
                patch("src.validation.benchmark_harness.psutil", None):
            with self.assertRaises(KeyboardInterrupt):
                _run_monitored_subprocess(["python", "-V"], self.root, log_path)

        fake_proc.terminate.assert_called_once()
        fake_proc.kill.assert_called_once()

    def test_session_outputs_metrics_and_protected_reconciliation(self):
        session_dir = self.root / "benchmarks" / "session_test"

        def fake_subproc(cmd, cwd, log_path, poll_seconds=0.05):
            limit = int(cmd[cmd.index("--limit") + 1])
            run_dir = Path(cmd[cmd.index("--staging-dir") + 1])
            self._emit_staged_web_output(run_dir, limit)
            Path(log_path).parent.mkdir(parents=True, exist_ok=True)
            Path(log_path).write_text("Elapsed seconds: 0.25\nWeb ingestion: SUCCESS\n", encoding="utf-8")
            return {
                "exit_code": 0,
                "wall_seconds": 0.5,
                "sample_count": 2,
                "sampling_interval_seconds": poll_seconds,
                "peak_sampled_rss_bytes": 10_000_000,
                "peak_sampled_cpu_percent": 50.0,
                "counters_source": "unavailable",
                "user_cpu_seconds": None,
                "system_cpu_seconds": None,
                "os_peak_working_set_bytes": None,
                "io_read_bytes": None,
                "io_write_bytes": None,
                "io_read_count": None,
                "io_write_count": None,
            }

        with patch("src.validation.benchmark_harness._run_monitored_subprocess", side_effect=fake_subproc), \
                patch("src.validation.benchmark_harness.load_historical_web_index", return_value={}):
            report = run_benchmark_session(
                limits=(1, 2),
                session_dir=session_dir,
                source_path=self.source,
                canonical_staging=self.canonical,
                project_root=self.root,
            )

        self.assertTrue(report["protected_staging_reconciliation"]["identical"])
        self.assertFalse(report["disk_preflight"]["is_guaranteed_upper_bound"])
        self.assertGreater(report["disk_preflight"]["available_bytes"], 0)
        self.assertEqual(len(report["runs"]), 2)
        second = report["runs"][1]
        self.assertEqual(second["actual_input_records"], 2)
        self.assertEqual(second["pipeline_reported_elapsed_seconds"], 0.25)
        self.assertEqual(second["counters_source"], "unavailable")
        self.assertIsNone(second["average_cpu_single_core_percent"])
        self.assertGreater(second["compression_ratio_vs_serialized"], 1.0)
        self.assertTrue((session_dir / "benchmark_results.json").is_file())
        with (session_dir / "benchmark_summary.csv").open(encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual([int(r["requested_records"]) for r in rows], [1, 2])

    def test_compare_snapshots_detects_tampering(self):
        before = snapshot_directory(self.canonical)
        (self.canonical / "sentinel.txt").write_text("tampered!", encoding="utf-8")
        diff = compare_snapshots(before, snapshot_directory(self.canonical))
        self.assertFalse(diff["identical"])
        self.assertEqual(diff["modified"], ["sentinel.txt"])


if __name__ == "__main__":
    unittest.main()
