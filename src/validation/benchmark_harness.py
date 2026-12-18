"""External subprocess benchmark harness for local web ingestion scaling runs."""
import argparse
import csv
import ctypes
import ctypes.wintypes as wintypes
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import subprocess
import sys
import time

try:
    import psutil
except ImportError:
    psutil = None

from src.ingestion.config import PROJECT_ROOT, SOURCE_MANIFEST, STAGING_DIR, WEB_SOURCE
from src.ingestion.warehouse_manifest import validate_manifest
from src.utils.storage import fingerprint

DEFAULT_LIMITS = (10_000, 100_000, 1_000_000, 10_000_000)
LIMIT_LABELS = {10_000: "10k", 100_000: "100k", 1_000_000: "1m", 10_000_000: "10m"}
HISTORICAL_DIRS = (
    ("local_staging", STAGING_DIR),
    ("benchmarks/100k", WEB_SOURCE.parent / "benchmarks" / "100k"),
    ("benchmarks/1m", WEB_SOURCE.parent / "benchmarks" / "1m"),
    ("benchmarks/10m", WEB_SOURCE.parent / "benchmarks" / "10m"),
)
METRIC_DEFINITIONS = {
    "wall_seconds": "Monotonic subprocess wall time (time.perf_counter) around web_pipeline launch to wait.",
    "records_per_second": "actual_input_records / wall_seconds.",
    "os_peak_working_set_bytes": "Exact Win32 GetProcessMemoryInfo PeakWorkingSetSize from process handle before close (~15.625ms kernel tick floor for CPU times); null if unavailable.",
    "user_cpu_seconds": "Exact OS process user CPU time (Win32 GetProcessTimes or psutil fallback); null if unavailable.",
    "system_cpu_seconds": "Exact OS process kernel CPU time (Win32 GetProcessTimes or psutil fallback); null if unavailable.",
    "average_cpu_single_core_percent": "100 * (user_cpu_seconds + system_cpu_seconds) / wall_seconds (100% = 1 logical core).",
    "average_cpu_all_cores_percent": "100 * (user_cpu_seconds + system_cpu_seconds) / (wall_seconds * logical_cpus).",
    "peak_sampled_rss_bytes": "Maximum RSS observed via 50ms psutil polling after initial interval; null if process exits before first poll.",
    "peak_sampled_cpu_percent": "Maximum process CPU% observed via 50ms psutil polling after discarding priming baseline; null if process exits before first poll.",
    "io_read_bytes": "Exact Win32 GetProcessIoCounters ReadTransferCount (or psutil fallback); includes cached reads counted by Windows I/O manager.",
    "io_write_bytes": "Exact Win32 GetProcessIoCounters WriteTransferCount (or psutil fallback).",
    "compression_ratio_vs_serialized": "uncompressed_serialized_csv_bytes / compressed_data_bytes.",
    "compression_ratio_vs_input_prefix": "input_csv_prefix_bytes / compressed_raw_bytes.",
}
RESERVED_BENCHMARK_DIRS = ("100k", "1m", "10m")
ESTIMATED_COMMITTED_BYTES_PER_RECORD = 105
MIN_RUN_BYTES_ESTIMATE = 1024 * 1024
HEADROOM_FLOOR_BYTES = 256 * 1024 * 1024
DISK_ESTIMATION_FORMULA = (
    "sum(max(limit * 105, 1 MiB)) [committed across levels] + "
    "max(max(limit * 105, 1 MiB)) [peak temp staging] + "
    "0.25 * (committed + temp) + 256 MiB [conservative heuristic, not a guaranteed upper bound]"
)

if os.name == "nt":
    class _FILETIME(ctypes.Structure):
        _fields_ = [("dwLowDateTime", wintypes.DWORD), ("dwHighDateTime", wintypes.DWORD)]

    class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    class _IO_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("ReadOperationCount", ctypes.c_uint64),
            ("WriteOperationCount", ctypes.c_uint64),
            ("OtherOperationCount", ctypes.c_uint64),
            ("ReadTransferCount", ctypes.c_uint64),
            ("WriteTransferCount", ctypes.c_uint64),
            ("OtherTransferCount", ctypes.c_uint64),
        ]

    class _MEMORYSTATUSEX(ctypes.Structure):
        _fields_ = [
            ("dwLength", wintypes.DWORD),
            ("dwMemoryLoad", wintypes.DWORD),
            ("ullTotalPhys", ctypes.c_uint64),
            ("ullAvailPhys", ctypes.c_uint64),
            ("ullTotalPageFile", ctypes.c_uint64),
            ("ullAvailPageFile", ctypes.c_uint64),
            ("ullTotalVirtual", ctypes.c_uint64),
            ("ullAvailVirtual", ctypes.c_uint64),
            ("ullAvailExtendedVirtual", ctypes.c_uint64),
        ]


def _get_kernel32():
    """Return kernel32 WinDLL with explicit pointer-safe argtypes/restype on Windows."""
    if os.name != "nt":
        return None
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.GetProcessTimes.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
    ]
    k32.GetProcessTimes.restype = wintypes.BOOL
    k32.K32GetProcessMemoryInfo.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_PROCESS_MEMORY_COUNTERS),
        wintypes.DWORD,
    ]
    k32.K32GetProcessMemoryInfo.restype = wintypes.BOOL
    k32.GetProcessIoCounters.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_IO_COUNTERS),
    ]
    k32.GetProcessIoCounters.restype = wintypes.BOOL
    k32.GlobalMemoryStatusEx.argtypes = [ctypes.POINTER(_MEMORYSTATUSEX)]
    k32.GlobalMemoryStatusEx.restype = wintypes.BOOL
    return k32


def _read_cpu_brand():
    if os.name == "nt":
        try:
            import winreg
            key_path = r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, key_path) as key:
                value, _ = winreg.QueryValueEx(key, "ProcessorNameString")
                return str(value).strip()
        except OSError:
            pass
    return platform.processor() or None


def _total_ram_bytes():
    if psutil is not None:
        return int(psutil.virtual_memory().total)
    k32 = _get_kernel32()
    if k32 is not None:
        status = _MEMORYSTATUSEX(dwLength=ctypes.sizeof(_MEMORYSTATUSEX))
        if k32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return int(status.ullTotalPhys)
    return None


def _git_metadata(project_root):
    try:
        head = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=project_root, text=True
        ).strip()
        dirty = bool(
            subprocess.check_output(
                ["git", "status", "--short", "--untracked-files=all"],
                cwd=project_root, text=True,
            ).strip()
        )
        return {"git_commit": head, "git_dirty": dirty}
    except (OSError, subprocess.CalledProcessError):
        return {"git_commit": None, "git_dirty": None}


def collect_environment(
    project_root=PROJECT_ROOT,
    source_manifest=SOURCE_MANIFEST,
    source_path=WEB_SOURCE,
    storage_path=None,
):
    """Collect host software/hardware metadata and pinned source manifest info."""
    source_meta = None
    source_name = Path(source_path).name
    if Path(source_manifest).is_file():
        manifest = json.loads(Path(source_manifest).read_text(encoding="utf-8"))
        source_meta = next(
            (item for item in manifest.get("files", []) if item["filename"] == source_name),
            None,
        )
    target_disk = Path(storage_path or project_root)
    while not target_disk.exists() and target_disk.parent != target_disk:
        target_disk = target_disk.parent
    disk = shutil.disk_usage(target_disk)
    return {
        "python_version": platform.python_version(),
        "python_executable": sys.executable,
        "platform": platform.platform(),
        "os_system": platform.system(),
        "os_release": platform.release(),
        "os_version": platform.version(),
        "machine": platform.machine(),
        "cpu_model": _read_cpu_brand(),
        "logical_cpus": os.cpu_count(),
        "physical_cpus": psutil.cpu_count(logical=False) if psutil else None,
        "total_ram_bytes": _total_ram_bytes(),
        "psutil_version": getattr(psutil, "__version__", None),
        "drive_free_bytes": int(disk.free),
        "source_filename": source_name,
        "source_sha256": source_meta["sha256"] if source_meta else None,
        "source_size_bytes": source_meta["size_bytes"] if source_meta else None,
        "cache_state": "uncontrolled_os_page_cache",
        "timing_resolution_note": (
            "Wall time uses time.perf_counter(); Windows kernel CPU times quantize at ~15.625ms ticks."
        ),
        **_git_metadata(project_root),
    }


def snapshot_directory(root):
    """Capture immutable file inventory (relative path, SHA-256, size, mtime_ns)."""
    root = Path(root)
    if not root.exists():
        return {}
    entries = {}
    for path in sorted(root.rglob("*")):
        if path.is_file():
            stat = path.stat()
            rel = path.relative_to(root).as_posix()
            entries[rel] = {
                "sha256": fingerprint(path),
                "size_bytes": int(stat.st_size),
                "mtime_ns": int(stat.st_mtime_ns),
            }
    return entries


def compare_snapshots(before, after):
    """Verify exact equivalence between two directory snapshots."""
    added = sorted(set(after) - set(before))
    removed = sorted(set(before) - set(after))
    modified = sorted(
        key for key in before
        if key in after and before[key] != after[key]
    )
    return {
        "identical": not (added or removed or modified),
        "before_count": len(before),
        "after_count": len(after),
        "added": added,
        "removed": removed,
        "modified": modified,
    }


def measure_input_prefix_bytes(source_path, limit):
    """Count exact bytes of CSV header + first `limit` logical CSV rows outside timed run."""
    total = 0
    rows = 0
    in_quotes = False
    with Path(source_path).open("rb") as handle:
        for line in handle:
            total += len(line)
            if line.count(b'"') % 2 == 1:
                in_quotes = not in_quotes
            if not in_quotes:
                rows += 1
                if rows == limit + 1:
                    return total
    raise RuntimeError(
        f"Source {source_path} ended after {max(rows - 1, 0)} rows; expected {limit}"
    )


def _gzip_uncompressed_size(path):
    total = 0
    with gzip.GzipFile(filename=path, mode="rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            total += len(chunk)
    return total


def _win32_counters_from_handle(handle):
    k32 = _get_kernel32()
    if k32 is None or handle is None:
        return None
    try:
        win_handle = wintypes.HANDLE(int(handle))
        ct, et, kt, ut = _FILETIME(), _FILETIME(), _FILETIME(), _FILETIME()
        pmc = _PROCESS_MEMORY_COUNTERS(cb=ctypes.sizeof(_PROCESS_MEMORY_COUNTERS))
        io = _IO_COUNTERS()
        ok_t = k32.GetProcessTimes(win_handle, ctypes.byref(ct), ctypes.byref(et), ctypes.byref(kt), ctypes.byref(ut))
        ok_m = k32.K32GetProcessMemoryInfo(win_handle, ctypes.byref(pmc), pmc.cb)
        ok_i = k32.GetProcessIoCounters(win_handle, ctypes.byref(io))
        if not (ok_t and ok_m and ok_i):
            return None
        return {
            "counters_source": "win32_handle",
            "user_cpu_seconds": ((ut.dwHighDateTime << 32) | ut.dwLowDateTime) / 1e7,
            "system_cpu_seconds": ((kt.dwHighDateTime << 32) | kt.dwLowDateTime) / 1e7,
            "os_peak_working_set_bytes": int(pmc.PeakWorkingSetSize),
            "io_read_bytes": int(io.ReadTransferCount),
            "io_write_bytes": int(io.WriteTransferCount),
            "io_read_count": int(io.ReadOperationCount),
            "io_write_count": int(io.WriteOperationCount),
        }
    except (TypeError, ValueError, OSError):
        return None


def _terminate_child_safely(proc, timeout_seconds=5):
    """Ensure active subprocess is terminated and reaped without masking original error."""
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
        try:
            proc.wait(timeout=timeout_seconds)
            return
        except subprocess.TimeoutExpired:
            print(
                f"Benchmark subprocess PID {proc.pid} did not exit after terminate(); killing.",
                file=sys.stderr,
            )
            proc.kill()
            proc.wait(timeout=timeout_seconds)
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"Benchmark subprocess cleanup warning for PID {proc.pid}: {exc}", file=sys.stderr)


def _run_monitored_subprocess(command, cwd, log_path, poll_seconds=0.05):
    """Execute subprocess and collect monotonic wall time, sampled psutil, and exact OS counters."""
    log_path = Path(log_path)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    peak_rss = None
    peak_cpu = None
    sample_count = 0
    psutil_last = {}

    with log_path.open("w", encoding="utf-8", errors="replace") as log_file:
        started = time.perf_counter()
        proc = subprocess.Popen(
            command,
            cwd=cwd,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            monitor = None
            if psutil is not None:
                try:
                    monitor = psutil.Process(proc.pid)
                    monitor.cpu_percent(interval=None)
                except psutil.Error:
                    monitor = None

            while True:
                try:
                    proc.wait(timeout=poll_seconds)
                    break
                except subprocess.TimeoutExpired:
                    pass
                if monitor is not None:
                    try:
                        mi = monitor.memory_info()
                        ct = monitor.cpu_times()
                        cpu_pct = monitor.cpu_percent(interval=None)
                        sample_count += 1
                        peak_rss = mi.rss if peak_rss is None else max(peak_rss, mi.rss)
                        peak_cpu = cpu_pct if peak_cpu is None else max(peak_cpu, cpu_pct)
                        io_data = None
                        try:
                            io = monitor.io_counters()
                            io_data = (
                                int(io.read_bytes), int(io.write_bytes),
                                int(io.read_count), int(io.write_count),
                            )
                        except (psutil.Error, AttributeError):
                            pass
                        psutil_last = {
                            "user": float(ct.user),
                            "system": float(ct.system),
                            "peak_wset": getattr(mi, "peak_wset", None),
                            "io": io_data,
                        }
                    except psutil.NoSuchProcess:
                        break
                    except psutil.Error:
                        pass

            exact = _win32_counters_from_handle(getattr(proc, "_handle", None))
            exit_code = proc.wait()
            wall_seconds = time.perf_counter() - started
        except BaseException:
            _terminate_child_safely(proc)
            raise

    if exact is None and psutil_last:
        io_data = psutil_last["io"]
        exact = {
            "counters_source": "psutil_last_sample",
            "user_cpu_seconds": psutil_last["user"],
            "system_cpu_seconds": psutil_last["system"],
            "os_peak_working_set_bytes": psutil_last["peak_wset"],
            "io_read_bytes": io_data[0] if io_data else None,
            "io_write_bytes": io_data[1] if io_data else None,
            "io_read_count": io_data[2] if io_data else None,
            "io_write_count": io_data[3] if io_data else None,
        }
    elif exact is None:
        exact = {
            "counters_source": "unavailable",
            "user_cpu_seconds": None,
            "system_cpu_seconds": None,
            "os_peak_working_set_bytes": None,
            "io_read_bytes": None,
            "io_write_bytes": None,
            "io_read_count": None,
            "io_write_count": None,
        }

    return {
        "exit_code": exit_code,
        "wall_seconds": wall_seconds,
        "sample_count": sample_count,
        "sampling_interval_seconds": poll_seconds,
        "peak_sampled_rss_bytes": peak_rss,
        "peak_sampled_cpu_percent": peak_cpu,
        **exact,
    }


def load_historical_web_index():
    """Index committed web batch checksums from historical staging/benchmark roots."""
    index = {}
    for label, directory in HISTORICAL_DIRS:
        manifest_dir = Path(directory) / "manifests" / "web"
        if not manifest_dir.is_dir():
            continue
        for mp in sorted(manifest_dir.glob("*.json")):
            manifest = json.loads(mp.read_text(encoding="utf-8"))
            key = (
                manifest["source_file_sha256"],
                manifest["start_ordinal"],
                manifest["end_ordinal"],
                manifest["contract_version"],
            )
            index.setdefault(key, []).append((label, manifest))
    return index


def verify_run_outputs(run_dir, limit, historical_index):
    """Validate manifests, object hashes, counts, orphans, and historical checksum parity."""
    run_dir = Path(run_dir)
    manifest_paths = sorted((run_dir / "manifests" / "web").glob("*.json"))
    if not manifest_paths:
        raise ValueError(f"No web manifests found in {run_dir}")
    manifests = [validate_manifest(path, run_dir) for path in manifest_paths]
    all_files = {
        p.relative_to(run_dir).as_posix()
        for p in run_dir.rglob("*")
        if p.is_file()
    }
    referenced = set()
    actual_input = actual_accepted = actual_rejected = 0
    compressed_raw = compressed_quarantine = uncompressed_bytes = manifest_bytes = 0
    historical_matches = 0

    for manifest in manifests:
        if manifest["source_system"] != "web":
            raise ValueError(f"Unexpected source_system: {manifest['source_system']}")
        actual_input += manifest["input_count"]
        actual_accepted += manifest["accepted_count"]
        actual_rejected += manifest["rejected_count"]

        mp = run_dir / "manifests" / "web" / f"{manifest['batch_id']}.json"
        referenced.add(mp.relative_to(run_dir).as_posix())
        manifest_bytes += mp.stat().st_size

        raw_obj = manifest["objects"]["raw"]
        q_obj = manifest["objects"]["quarantine"]
        referenced.add(raw_obj["object_key"])
        referenced.add(q_obj["object_key"])
        compressed_raw += raw_obj["size_bytes"]
        compressed_quarantine += q_obj["size_bytes"]
        uncompressed_bytes += _gzip_uncompressed_size(run_dir / raw_obj["object_key"])
        uncompressed_bytes += _gzip_uncompressed_size(run_dir / q_obj["object_key"])

        hkey = (
            manifest["source_file_sha256"],
            manifest["start_ordinal"],
            manifest["end_ordinal"],
            manifest["contract_version"],
        )
        for origin, ref_manifest in historical_index.get(hkey, []):
            if (
                ref_manifest["batch_id"] != manifest["batch_id"]
                or ref_manifest["objects"]["raw"]["sha256"] != raw_obj["sha256"]
                or ref_manifest["objects"]["quarantine"]["sha256"] != q_obj["sha256"]
            ):
                raise RuntimeError(
                    f"Historical checksum mismatch vs {origin} for {hkey}"
                )
            historical_matches += 1

    if actual_input != limit or actual_input != actual_accepted + actual_rejected:
        raise RuntimeError(
            f"Record reconciliation failed: limit={limit} input={actual_input} "
            f"accepted={actual_accepted} rejected={actual_rejected}"
        )
    if all_files != referenced:
        raise RuntimeError(
            f"Staging tree discrepancy: orphans={sorted(all_files - referenced)} "
            f"missing={sorted(referenced - all_files)}"
        )

    compressed_total = compressed_raw + compressed_quarantine
    return {
        "actual_input_records": actual_input,
        "accepted_records": actual_accepted,
        "rejected_records": actual_rejected,
        "batch_count": len(manifests),
        "compressed_raw_bytes": compressed_raw,
        "compressed_quarantine_bytes": compressed_quarantine,
        "compressed_data_bytes": compressed_total,
        "manifest_bytes": manifest_bytes,
        "output_storage_bytes": compressed_total + manifest_bytes,
        "uncompressed_serialized_csv_bytes": uncompressed_bytes,
        "compression_ratio_vs_serialized": (
            round(uncompressed_bytes / compressed_total, 4) if compressed_total else None
        ),
        "historical_matches_verified": historical_matches,
        "manifest_validation": "PASSED",
    }


def _parse_pipeline_elapsed(log_path):
    text = Path(log_path).read_text(encoding="utf-8", errors="replace")
    match = re.search(r"Elapsed seconds:\s*([0-9]+(?:\.[0-9]+)?)", text)
    return float(match.group(1)) if match else None


def resolve_session_dir(session_dir, source_path, canonical_staging, project_root=PROJECT_ROOT):
    """Resolve and strictly isolate benchmark session directory under rees46/benchmarks."""
    canonical = Path(canonical_staging).resolve()
    bench_root = (Path(source_path).resolve().parent / "benchmarks").resolve()
    if session_dir is None:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        session_path = (bench_root / f"session_{stamp}_{secrets.token_hex(3)}").resolve()
    else:
        raw_path = Path(session_dir)
        session_path = raw_path.resolve()

    if session_path == canonical or session_path.is_relative_to(canonical) or canonical.is_relative_to(session_path):
        raise ValueError("Benchmark session directory must not overlap canonical local_staging")
    if session_path == bench_root or not session_path.is_relative_to(bench_root):
        raise ValueError(f"Benchmark session directory must reside strictly under {bench_root}")
    for reserved in RESERVED_BENCHMARK_DIRS:
        reserved_path = (bench_root / reserved).resolve()
        if session_path == reserved_path or session_path.is_relative_to(reserved_path):
            raise ValueError(f"Refusing to reuse historical benchmark directory: {reserved}")
    if session_path.exists() and any(session_path.iterdir()):
        raise ValueError(f"Benchmark session directory must be empty: {session_path}")

    # Confirm generated session path is excluded from Git when running inside a repository.
    if Path(project_root, ".git").exists():
        check = subprocess.run(
            ["git", "check-ignore", "--quiet", str(session_path)],
            cwd=project_root,
            capture_output=True,
            text=True,
        )
        if check.returncode == 1:
            raise ValueError(f"Benchmark session path is not Git-ignored: {session_path}")
    return session_path


def estimate_required_disk_bytes(limits):
    """Conservative heuristic estimate (not a guaranteed upper bound) based on ~96 B/rec historical output."""
    per_run = [max(int(limit) * ESTIMATED_COMMITTED_BYTES_PER_RECORD, MIN_RUN_BYTES_ESTIMATE) for limit in limits]
    committed_total = sum(per_run)
    peak_temp = max(per_run)
    headroom = int(0.25 * (committed_total + peak_temp)) + HEADROOM_FLOOR_BYTES
    return {
        "estimated_committed_bytes": committed_total,
        "estimated_peak_temp_bytes": peak_temp,
        "safety_headroom_bytes": headroom,
        "estimated_required_bytes": committed_total + peak_temp + headroom,
        "estimation_formula": DISK_ESTIMATION_FORMULA,
        "is_guaranteed_upper_bound": False,
    }


def check_disk_preflight(session_path, limits):
    """Verify sufficient available storage on the actual benchmark output volume."""
    probe = Path(session_path)
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    available_bytes = int(shutil.disk_usage(probe).free)
    estimate = estimate_required_disk_bytes(limits)
    preflight = {
        "volume_probe_path": str(probe),
        "available_bytes": available_bytes,
        **estimate,
    }
    if available_bytes < estimate["estimated_required_bytes"]:
        raise RuntimeError(
            f"Insufficient disk space at {probe}: available={available_bytes} bytes, "
            f"estimated_required={estimate['estimated_required_bytes']} bytes"
        )
    return preflight


def run_benchmark_session(
    limits=DEFAULT_LIMITS,
    session_dir=None,
    python_executable=sys.executable,
    source_path=WEB_SOURCE,
    canonical_staging=STAGING_DIR,
    project_root=PROJECT_ROOT,
):
    """Execute isolated web ingestion scaling runs with full verification and telemetry."""
    harness_started = time.perf_counter()
    canonical = Path(canonical_staging).resolve()
    session_path = resolve_session_dir(
        session_dir=session_dir,
        source_path=source_path,
        canonical_staging=canonical,
        project_root=project_root,
    )
    disk_preflight = check_disk_preflight(session_path, limits)
    session_path.mkdir(parents=True, exist_ok=True)
    env_info = collect_environment(
        project_root=project_root,
        source_path=source_path,
        storage_path=session_path,
    )
    logical_cpus = env_info["logical_cpus"] or 1
    historical_index = load_historical_web_index()
    before_canonical = snapshot_directory(canonical)
    runs = []

    try:
        for order_idx, limit in enumerate(limits, start=1):
            label = LIMIT_LABELS.get(limit, f"n_{limit}")
            run_dir = session_path / "outputs" / label
            if run_dir.exists() and any(run_dir.iterdir()):
                raise ValueError(f"Run output directory must start clean: {run_dir}")
            run_dir.mkdir(parents=True, exist_ok=True)
            log_path = session_path / "logs" / f"{label}.log"

            cmd = [
                str(python_executable), "-B", "-m",
                "src.ingestion.web_pipeline",
                "--limit", str(limit),
                "--staging-dir", str(run_dir),
            ]
            metrics = _run_monitored_subprocess(cmd, cwd=project_root, log_path=log_path)
            if metrics["exit_code"] != 0:
                raise RuntimeError(
                    f"Benchmark subprocess failed for limit={limit} (exit={metrics['exit_code']})"
                )

            input_bytes = measure_input_prefix_bytes(source_path, limit)
            verified = verify_run_outputs(run_dir, limit, historical_index)
            wall = metrics["wall_seconds"]
            user_cpu = metrics["user_cpu_seconds"]
            sys_cpu = metrics["system_cpu_seconds"]
            total_cpu = (
                user_cpu + sys_cpu
                if user_cpu is not None and sys_cpu is not None
                else None
            )
            avg_single = (100.0 * total_cpu / wall) if total_cpu is not None and wall > 0 else None
            avg_all = (avg_single / logical_cpus) if avg_single is not None else None
            raw_gz = verified["compressed_raw_bytes"]

            runs.append({
                "execution_order": order_idx,
                "label": label,
                "requested_records": limit,
                **verified,
                "input_csv_prefix_bytes": input_bytes,
                "compression_ratio_vs_input_prefix": (
                    round(input_bytes / raw_gz, 4) if raw_gz else None
                ),
                **metrics,
                "pipeline_reported_elapsed_seconds": _parse_pipeline_elapsed(log_path),
                "records_per_second": round(verified["actual_input_records"] / wall, 2) if wall > 0 else None,
                "total_cpu_seconds": total_cpu,
                "average_cpu_single_core_percent": round(avg_single, 2) if avg_single is not None else None,
                "average_cpu_all_cores_percent": round(avg_all, 2) if avg_all is not None else None,
                "command": cmd,
                "output_dir": str(run_dir),
                "log_path": str(log_path),
            })
    finally:
        after_canonical = snapshot_directory(canonical)
        reconciliation = compare_snapshots(before_canonical, after_canonical)

    if not reconciliation["identical"]:
        raise RuntimeError(f"Canonical staging modified during benchmark: {reconciliation}")

    report = {
        "session_dir": str(session_path),
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "harness_total_seconds": round(time.perf_counter() - harness_started, 4),
        "environment": env_info,
        "disk_preflight": disk_preflight,
        "metric_definitions": METRIC_DEFINITIONS,
        "protected_staging_reconciliation": reconciliation,
        "runs": runs,
    }
    json_path = session_path / "benchmark_results.json"
    csv_path = session_path / "benchmark_summary.csv"
    json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

    csv_fields = [
        "execution_order", "label", "requested_records", "actual_input_records",
        "accepted_records", "rejected_records", "batch_count", "exit_code",
        "wall_seconds", "pipeline_reported_elapsed_seconds", "records_per_second",
        "counters_source", "os_peak_working_set_bytes", "peak_sampled_rss_bytes",
        "user_cpu_seconds", "system_cpu_seconds", "average_cpu_single_core_percent",
        "average_cpu_all_cores_percent", "peak_sampled_cpu_percent",
        "io_read_bytes", "io_write_bytes", "input_csv_prefix_bytes",
        "uncompressed_serialized_csv_bytes", "compressed_data_bytes",
        "output_storage_bytes", "compression_ratio_vs_serialized",
        "compression_ratio_vs_input_prefix", "historical_matches_verified",
    ]
    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=csv_fields)
        writer.writeheader()
        for row in runs:
            writer.writerow({field: row.get(field) for field in csv_fields})

    return report


def _parse_limits(values):
    limits = []
    for item in values:
        val = int(item)
        if val < 1:
            raise argparse.ArgumentTypeError("Record limit must be positive")
        limits.append(val)
    return tuple(limits)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Run isolated Customer360 web ingestion benchmarks"
    )
    parser.add_argument(
        "--limits", nargs="+", default=list(DEFAULT_LIMITS),
        help="Record limits to benchmark sequentially (default: 10000 100000 1000000 10000000)",
    )
    parser.add_argument(
        "--session-dir", type=Path, default=None,
        help="Optional session output directory under rees46/benchmarks",
    )
    args = parser.parse_args(argv)
    report = run_benchmark_session(
        limits=_parse_limits(args.limits),
        session_dir=args.session_dir,
    )
    print(json.dumps({
        "session_dir": report["session_dir"],
        "runs": len(report["runs"]),
        "harness_total_seconds": report["harness_total_seconds"],
        "protected_staging_identical": report["protected_staging_reconciliation"]["identical"],
        "protected_staging_files": report["protected_staging_reconciliation"]["after_count"],
    }, indent=2))


if __name__ == "__main__":
    main()
