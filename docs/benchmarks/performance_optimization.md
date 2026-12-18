# Customer360 — Phase 10.5 Performance Optimization Report

Final engineering documentation and paired comparative benchmark report for Phase 10.5 local optimization work, complementing the preserved pre-optimization baseline in [performance_baseline.md](performance_baseline.md).

---

## 1. Executive Summary

Phase 10.5 targeted pure-Python execution overhead in local web ingestion and local warehouse manifest/object validation while preserving identical data contracts, cryptographic lineage verification, gzip output bytes, warehouse load plans, and canonical staging data.

Across paired comparative benchmarks executed on native Windows against baseline commit `a2aecc51e88db10425c2c5fcf7439d0343f6601c`:

- **10M Web Ingestion (single paired comparison)**: Wall-clock runtime dropped from `454.6012992 s` to `341.4890720 s` (**`-24.88%`**, `-113.1122272 s`), throughput rose from `21,997.30` to `29,283.51` records/s (**`+33.12%`**), total CPU dropped from `447.015625 s` to `335.312500 s` (**`-24.99%`**), and peak working set decreased slightly from `233.03 MiB` (`244,350,976 B`) to `231.92 MiB` (`243,187,712 B`, `-0.48%`).
- **Repeated 1M Web Ingestion (`n = 3` per implementation)**: Median runtime decreased from `58.1734364 s` to `46.9663121 s` (**`-19.27%`**, `-11.2071243 s`), median throughput increased from `17,189.98` to `21,291.86` records/s (**`+23.86%`**), and median total CPU dropped from `57.375000 s` to `46.281250 s` (**`-19.34%`**).
- **Repeated Local Warehouse Validation (`n = 3` alternating pairs, `1,710,000` accepted / `1,910,000` physical CSV rows)**: Median runtime moved from `11.8114532 s` to `11.4808395 s` (**`-2.80%`**; mean `-6.13%`), median accepted throughput moved from `144,774.73` to `148,943.81` records/s (**`+2.88%`**), median total CPU dropped `-2.55%`, and median peak working set dropped `-1.89%`. Individual warehouse ranges overlapped (`11.4093–13.2828 s` vs `11.1266–11.6582 s`), with one optimized run (`opt_3 = 11.6581767 s`) slower than one original run (`orig_3 = 11.4092592 s`).
- **Correctness & Determinism**: All `345` native Windows tests (`15` new tests added to the `330`-test baseline) and all `18` comparative benchmark measurements exited `0` with `0` rejected records, byte-identical serialized CSV and gzip outputs, `356` matching historical parity checks across both implementations, identical warehouse plan digest (`b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1`), `59` unchanged canonical staging files, and unchanged fingerprints across all `14` modified files.

---

## 2. Original Bottleneck Analysis (`cProfile` Baseline Findings)

The Step 10.4 `cProfile` profiles documented in [performance_baseline.md](performance_baseline.md) (`96.247 s` profiled / `100,842,176` calls for 1M web ingestion; `14.845 s` profiled / `9,506,072` calls for `LOCAL_DRY_RUN` warehouse validation) include profiler instrumentation overhead proportional to Python call count, and parent `cumtime` figures include nested child callees (therefore `cumtime` values cannot be summed):

1. **Repeated regex cache lookups and wrapper dispatch**: Dynamic `re.fullmatch(...)` (`5,000,060` calls, `11.300 s` `cumtime`) and `re.search(...)` calls inside `validate_web_row` and `web_occurrence_key` triggered `6,000,060` calls to `re._compile` (`5.076 s` `cumtime`). Because Python's `re` module caches compiled patterns internally, this cost came from repeated cache lookups and flag/type checks on every row rather than full regex re-compilation from scratch.
2. **Repeated occurrence-key prefix hashing & invariant checks**: `web_occurrence_key(checksum, ordinal)` ran `2,000,000` times per 1M events (`11.194 s` `cumtime`)—once at extraction in `src/ingestion/web_reader.py` and independently at publication in `src/ingestion/web_publisher.py`. Each invocation revalidated the invariant 64-character hex `checksum`, reconstructed `"web:{file_sha256}:{ordinal}"`, encoded the entire `70+` byte string to UTF-8, and hashed the invariant 69-byte prefix from initial state.
3. **Dictionary-based CSV serialization (`DictWriter`)**: `src/utils/storage.py:write_gzip_csv` (`43.101 s` `cumtime` including gzip/digest) paired with `src/ingestion/web_serializer.py:serialize_accepted` (`8.666 s` `cumtime`) created three temporary dictionaries per record, called `json.dumps([])` on empty warnings, and pushed `1,000,020` rows through `csv.DictWriter.writerow` (`33.077 s` `cumtime`), performing set-difference key validation and `18,000,000` `dict.get` lookups to assemble positional lists already known statically.
4. **Warehouse row-validation helper frames and eager string formatting**: Inside `src/ingestion/warehouse_manifest.py:validate_object` (`9.618 s` internal / `14.807 s` `cumtime` across `1,910,000` data rows + headers), calling `require(len(row) == len(header), f"Invalid CSV record width: {expected_key}")` per row executed `1,910,360` Python call frames, re-evaluated `len(header)` on every iteration (`4,331,288` total `len()` calls), and eagerly formatted ~`1.91M` error strings that were immediately discarded on valid rows.
5. **Fixed full-source SHA-256 verification**: `web_reader.py:verify_source` (`13.831 s` `cumtime` across `2` calls) streams all `5,668,612,855` bytes of `2019-Oct.csv` twice per pipeline invocation to enforce pre-read and post-read integrity.
6. **Gzip compression/decompression & CSV parsing**: C-level zlib compression (`11.845 s` `tottime` at 1M), C zlib inflate (`2.415 s` `tottime` plus `gzip.py` read buffering across `101,776` chunks in warehouse validation), and `_csv.reader` / `_csv.writer` C routines represent irreducible data-contract I/O costs under single-threaded deterministic compression (`mtime=0`).

---

## 3. Implemented Optimizations (Steps 10.5.1 – 10.5.5)

### Step 10.5.1 — Precompiled Regex Patterns & Boundary Validation

- **Target files**: `src/validation/web_contract.py`, `src/utils/lineage.py`, `tests/unit/test_web_contract.py`, `tests/unit/test_lineage.py`.
- **Original vs bottleneck**: Inline `re.search(r"\.\d{7,}", ...)` and `re.fullmatch(r"[0-9]{1,19}", ...)` in `validate_web_row`, plus `re.fullmatch(r"[0-9a-f]{64}", ...)` and `re.fullmatch(r"\d+\.\d+", ...)` in `lineage.py`, dispatched `6M` `re._compile` cache-lookup calls per 1M rows.
- **Technical correction**: Hoisted module-level precompiled `re.Pattern` constants (`FRACTIONAL_SECONDS_OVERFLOW_PATTERN`, `ID_PATTERN` alongside `SESSION_PATTERN` in `web_contract.py`; `SHA256_PATTERN` and `CONTRACT_VERSION_PATTERN` in `lineage.py`) and called `.search(...)` / `.fullmatch(...)` directly.
- **Why it helps & correctness**: Eliminates per-call pattern string/flag lookup in `re._compile` while preserving identical regex patterns, ASCII character classes, validation order, error codes, warning codes, public function signatures, and both full-source `verify_source()` passes.
- **Regression & trade-offs**: Added equivalence helpers (`_baseline_validate_web_row`, `_baseline_web_occurrence_key`) verifying boundary IDs, leading zeros, fractional timestamp overflows, Unicode digit rejection (`\u0661`), Cyrillic SHA-256 homoglyphs (`\u0430`), and whitespace/newline edges (`44 passed` focused; `332` host tests). Alternative numeric range parsing shortcuts replacing `ID_PATTERN` + `1 <= int(value) <= MAX_ID` were rejected to avoid edge-case drift on leading-zero strings.

### Step 10.5.2 — Reusable SHA-256 Prefix State & Exception Precedence

- **Target files**: `src/utils/lineage.py`, `src/ingestion/web_reader.py`, `src/ingestion/web_publisher.py`, `tests/unit/test_lineage.py`, `tests/unit/test_web_publisher.py`.
- **Original vs bottleneck**: Both `read_web_batches` and `publish_web_batch` called `web_occurrence_key(checksum, ordinal)` per record—`2,000,000` calls per 1M records—revalidating `SHA256_PATTERN` and re-hashing the invariant 69-byte `"web:{file_sha256}:"` prefix (exceeding SHA-256's 64-byte compression block) on every record.
- **Technical correction**: Added `make_web_occurrence_key(file_sha256: str)` in `src/utils/lineage.py` returning a per-source/per-batch closure over `hashlib.sha256(f"web:{file_sha256}:".encode("ascii")).copy`. Each record validates `type(ordinal) is int and ordinal >= 1`, copies the pre-hashed OpenSSL state (`digest = base_copy()`), feeds `b"%d" % ordinal`, and returns `.hexdigest()`. Both `read_web_batches` and `publish_web_batch` instantiate separate local closures without trusting caller-supplied keys. In Step 10.5.3 preflight (`Section 0`), an eager pre-loop `make_web_occurrence_key(checksum)` call in `publish_web_batch` was replaced with lazy first-iteration initialization **after** checking `source_file_sha256 != checksum`, `source_record_ordinal != ordinal`, and reading `record["source_occurrence_key"]`, restoring exact `KeyError` / `ValueError` precedence on simultaneously malformed batches (`float("nan")` or missing key + bad checksum).
- **Why it helps & correctness**: Completes the first 64-byte SHA-256 compression block and `SHA256_PATTERN` check once per source/batch (`0.4921 s -> 0.1852 s` across 200k isolated microbenchmark calls) with zero global mutable state, zero unbounded caches, byte-identical digest inputs, and preserved independent publisher recomputation.
- **Regression & trade-offs**: Added tests for checksum isolation, ordinal boundaries up to `10**19 + 7`, tampered keys, bad metadata precedence, and reader determinism. Skipping publisher recomputation or adding a global cache was rejected to maintain strict trust-boundary verification. POS and Mobile occurrence-key functions remain untouched to scope changes to the web path.

### Step 10.5.3 — Positional CSV Serialization & Shared Gzip Helper

- **Target files**: `src/utils/storage.py`, `src/ingestion/web_serializer.py`, `src/ingestion/web_publisher.py`, `tests/unit/test_storage.py`, `tests/unit/test_web_serializer.py`.
- **Original vs bottleneck**: `serialize_accepted` / `serialize_rejected` packed 3 dictionaries per row and always called `json.dumps(warnings)`, then `write_gzip_csv` (`DictWriter`) executed `rowdict.keys() - fieldnames` set checks and `18` dictionary lookups per row (`1.4704 s -> 0.5072 s` on 100k isolated CSV rows without gzip).
- **Technical correction**: Extracted shared `_write_gzip_rows(path, fields, rows, use_dict_writer)` in `src/utils/storage.py`, preserving `write_gzip_csv` (`DictWriter`) unchanged for CRM/POS/Mobile/tests while adding `write_gzip_csv_rows` (`csv.writer`, `lineterminator="\n"`, strict sequence `(list, tuple)` and exact field-width checks, `gzip.GzipFile(filename="", mode="wb", mtime=0)`, UTF-8, partial-file cleanup, and SHA-256 `file_digest`). Added `_metadata_row`, `serialize_accepted_row` (validating header column count and fast-pathing empty `list` warnings to `"[]"`), and `serialize_rejected_row` in `web_serializer.py`, wired only into `web_publisher.py`.
- **Why it helps & correctness**: Eliminates per-row dict creation, merge overhead, `18M` dict lookups, and empty `json.dumps([])` dispatch while producing byte-for-byte identical `.csv.gz` raw and quarantine files.
- **Regression & trade-offs**: Added gzip byte-equality tests covering normal accepted, quarantined, header-only empty, `None`/empty string, Unicode, quoted commas/newlines, decimal precision (`"199.9000"`), multiple warnings/errors, missing/extra fields, and deterministic replay. Global replacement of `write_gzip_csv` across CRM/POS/Mobile was rejected without auditing all other callers.

### Step 10.5.4 — Warehouse Row-Width Validation & Lazy Error Allocation

- **Target files**: `src/ingestion/warehouse_manifest.py`, `tests/unit/test_warehouse_manifest.py`.
- **Original vs bottleneck**: `validate_object` invoked `require(len(row) == len(header), f"Invalid CSV record width: {expected_key}")` on every physical CSV row across `38` objects (`1.91M` data rows + headers).
- **Technical correction**: Added module-level `CHECKSUM_PATTERN = re.compile(r"[0-9a-f]{64}")` for `valid_checksum`, hoisted `header_width = len(header)` once per object after verifying non-empty header, and replaced `require(...)` inside the `for row in reader:` loop with `if len(row) != header_width: raise ValueError(f"Invalid CSV record width: {expected_key}")`.
- **Why it helps & correctness**: Removes `1.91M` per-row Python call frames, `1.91M` redundant `len(header)` calls, and `1.91M` eager error f-string allocations while retaining full path containment, file size, SHA-256 `fingerprint`, `strict=True` CSV parsing, header/row width, and physical count reconciliation.
- **Regression & trade-offs**: Added 5 regression tests covering header-only objects, missing/extra CSV columns, quoted commas/embedded newlines, invalid UTF-8 / truncated / non-gzip / empty-header corruption, and invalid checksum formats (`64 passed` warehouse/orchestration tests). Wrapping `gzip.open` in an extra 256 KiB `BufferedReader` (`0.7339 s` vs `0.7203 s` on 300k rows) and `enumerate(reader, 1)` (`1.2917 s` vs `1.0234 s` on 500k rows) were both measured slower and rejected.

### Step 10.5.5 — Minor Allocation Audit & UTF-8 BOM Removal

- **Target file**: `tests/unit/test_mobile_components.py`.
- **Audit & correction**: Verified and stripped the leading 3-byte UTF-8 BOM (`b'\xef\xbb\xbf'`, `7,082 -> 7,079` bytes) from `tests/unit/test_mobile_components.py` while keeping all remaining bytes identical.
- **Rejected production changes**: Retained `{**record, ...}` in `web_router.py:route_web_batch` (required defensive non-mutating copy asserted by `test_web_router.py`), kept `_metadata_row` in `web_serializer.py` (avoids duplicating 8 metadata field expressions), kept `{"view", "cart", "purchase"}` (already folded to `frozenset` constant in Python 3.13 bytecode), and deferred `src/utils/lineage.py` duplicate `pos_batch_id` cleanup as `TD-10.5-001` to preserve benchmarked production code untouched.

---

## 4. Comparative Benchmark Methodology

- **Baseline commit (Original)**: Detached Git worktree at `a2aecc51e88db10425c2c5fcf7439d0343f6601c` (`git_dirty = False`), verified before any Step 10.5 optimizations.
- **Optimized implementation**: Main working tree at `HEAD = a2aecc51e88db10425c2c5fcf7439d0343f6601c` (`git_dirty = True`) with the exact `14` verified modified files.
- **Harness & environment parity**:
  - Identical normalized `src/validation/benchmark_harness.py` (`CRLF -> LF` normalized SHA-256 = `c2c3ea9bd4f5f931e022ea923677b6f2009b7c514e0b79c7685e2fbc44d1f0f8`; original CRLF physical SHA-256 = `286b49994877cd95e4a40bdcb57b9a7a0a27fe610bf558e647e5f9a38c0aa142`, `32,691 B`; optimized LF physical SHA-256 = `c2c3ea9bd4f5f931e022ea923677b6f2009b7c514e0b79c7685e2fbc44d1f0f8`, `31,914 B`).
  - Identical source `rees46/2019-Oct.csv` (`5,668,612,855 B`, SHA-256 `fedd938409b5f836ec89b39c861b13dad99fc7cd9beb1fddd97a2d50488b5b80`), linked via read-only NTFS hardlink into the detached worktree.
  - Shared read-only directory junctions into the detached worktree for `rees46/local_staging` (`59` files) and historical reference sets (`100k`, `1m`, `10m`); `load_historical_web_index()` verified identical (`101` distinct batch keys) across both checkouts prior to execution.
  - Same host & runtime: `Windows-11-10.0.26300-SP0`, `12th Gen Intel(R) Core(TM) i5-12450HX` (`8` physical cores, `12` logical CPUs), `16,873,545,728 B` RAM, Python `3.13.9`, `psutil 7.0.0`, batch size `100,000`, `PYTHONPATH` cleared during runs.
- **Execution plan**: Sequential fresh isolated output directories under each checkout's gitignored `rees46/benchmarks/` root:
  - One full-scale session (`10K -> 100K -> 1M -> 10M`) per implementation.
  - Two additional alternating `1M` sessions per implementation (`3` total fresh `1M` runs each).
  - Three alternating read-only `validate_staged_batches` subprocess runs per implementation (`mode = LOCAL_DRY_RUN`, `identity_knowledge_cutoff_utc = 2026-12-17T15:24:57.387293Z`).
- **Consolidated local artifacts (gitignored under `rees46/`)**:
  - Consolidated manifest: `rees46/benchmarks/compare_10_5_6_20261218T131317Z/comparison_manifest.json`
  - Original web sessions (`rees46/benchmarks/compare_10_5_6_20261218T131317Z/orig_artifacts/`): `session_20261218T131327Z_a6e3ed` (full), `session_20261218T133238Z_97803a` (`1M #2`), `session_20261218T133441Z_3d93a6` (`1M #3`)
  - Optimized web sessions (`rees46/benchmarks/`): `session_20261218T132408Z_ec44b3` (full), `session_20261218T133345Z_61b8fa` (`1M #2`), `session_20261218T133548Z_391a8a` (`1M #3`)
  - Warehouse recovery logs (`rees46/benchmarks/compare_10_5_6_20261218T131317Z/`): `warehouse_recovery_{orig,opt}_{1,2,3}.log` (`warehouse_orig_1.log` preserved as failed historical trace).
- **Host reproduction commands** (from the repository root, using the local gitignored harness):
  ```bash
  python -B -m src.validation.benchmark_harness
  python -B -m src.validation.benchmark_harness --limits 1000000
  python -B -c "import json; from src.orchestration.local_validation import validate_staged_batches; print(json.dumps(validate_staged_batches({'mode':'LOCAL_DRY_RUN','identity_knowledge_cutoff_utc':'2026-12-17T15:24:57.387293Z'}), sort_keys=True))"
  ```

---

## 5. Final Performance Results

All values below are recomputed directly from `rees46/benchmarks/compare_10_5_6_20261218T131317Z/comparison_manifest.json`, referenced `benchmark_results.json` / `benchmark_summary.csv` files, and `warehouse_recovery_*.log` files (`1 MiB = 1,048,576 B`).

### A. Full-Scale Paired Web Comparison

| Scale | Metric | Original | Optimized | Absolute Delta | % Delta |
|---|---|---:|---:|---:|---:|
| **10K** (`1` batch, `10,000` acc / `0` rej, `1` parity) | Wall time (s) | `14.7580685` | `14.2196292` | `-0.5384393` | `-3.65%` |
| | Throughput (rec/s) | `677.60` | `703.25` | `+25.65` | `+3.79%` |
| | CPU `user / sys / total` (s) | `8.078125 / 6.000000 / 14.078125` | `7.890625 / 6.031250 / 13.921875` | `-0.156250` | `-1.11%` |
| | Peak working set | `51,462,144 B` (`49.08 MiB`) | `50,720,768 B` (`48.37 MiB`) | `-741,376 B` | `-1.44%` |
| | Process Read / Write I/O (B) | `11,344,354,172 / 929,244` | `11,344,472,715 / 929,244` | `+118,543 / 0` | `+0.00%` |
| **100K** (`1` batch, `100,000` acc / `0` rej, `3` parity) | Wall time (s) | `17.9784214` | `17.7772282` | `-0.2011932` | `-1.12%` |
| | Throughput (rec/s) | `5,562.22` | `5,625.17` | `+62.95` | `+1.13%` |
| | CPU `user / sys / total` (s) | `11.687500 / 5.890625 / 17.578125` | `11.156250 / 6.328125 / 17.484375` | `-0.093750` | `-0.53%` |
| | Peak working set | `169,865,216 B` (`162.00 MiB`) | `170,532,864 B` (`162.63 MiB`) | `+667,648 B` | `+0.39%` |
| | Process Read / Write I/O (B) | `11,399,688,281 / 9,577,522` | `11,399,723,562 / 9,577,522` | `+35,281 / 0` | `+0.00%` |
| **1M** (`10` batches, `1,000,000` acc / `0` rej, `21` parity) | Wall time (s) | `60.9445675` | `46.9663121` | `-13.9782554` | **`-22.94%`** |
| | Throughput (rec/s) | `16,408.35` | `21,291.86` | `+4,883.51` | **`+29.76%`** |
| | CPU `user / sys / total` (s) | `51.421875 / 8.328125 / 59.750000` | `38.703125 / 7.468750 / 46.171875` | `-13.578125` | **`-22.72%`** |
| | Peak working set | `233,594,880 B` (`222.77 MiB`) | `233,242,624 B` (`222.44 MiB`) | `-352,256 B` | `-0.15%` |
| | Process Read / Write I/O (B) | `11,952,749,788 / 96,148,204` | `11,952,785,069 / 96,148,204` | `+35,281 / 0` | `+0.00%` |
| **10M** (`100` batches, `10,000,000` acc / `0` rej, `111` parity) | Wall time (s) | `454.6012992` | `341.4890720` | `-113.1122272` | **`-24.88%`** |
| | Throughput (rec/s) | `21,997.30` | `29,283.51` | `+7,286.21` | **`+33.12%`** |
| | CPU `user / sys / total` (s) | `424.421875 / 22.593750 / 447.015625` | `315.734375 / 19.578125 / 335.312500` | `-111.703125` | **`-24.99%`** |
| | Peak working set | `244,350,976 B` (`233.03 MiB`) | `243,187,712 B` (`231.92 MiB`) | `-1,163,264 B` | `-0.48%` |
| | Process Read / Write I/O (B) | `17,450,660,958 / 955,309,317` | `17,450,696,239 / 955,309,317` | `+35,281 / 0` | `+0.00%` |

### B. Web Storage & Compression Comparison (Identical Byte Outputs)

Both Original and Optimized produced `0`-byte differences across all four scales:

| Scale | Input Prefix CSV (B) | Serialized CSV (B) | Compressed Data (B) | Total Output Storage (B) | Ratio vs Serialized | Ratio vs Input Prefix |
|---:|---:|---:|---:|---:|---:|---:|
| **10K** | `1,335,786` | `4,359,930` | `928,087` | `929,130` | `4.6978x` | `1.4395x` |
| **100K** | `13,352,959` | `43,786,234` | `9,576,358` | `9,577,406` | `4.5723x` | `1.3944x` |
| **1M** | `133,570,257` | `439,769,124` | `96,137,557` | `96,148,083` | `4.5744x` | `1.3894x` |
| **10M** | `1,335,767,592` | `4,417,239,451` | `955,203,715` | `955,309,192` | `4.6244x` | `1.3984x` |

### C. Repeated 1M Web Analysis (`n = 3` per Implementation)

| Run | Original Wall / Rate / Total CPU / Peak WSet | Optimized Wall / Rate / Total CPU / Peak WSet |
|---|---|---|
| Run 1 (`full`) | `60.9445675 s` / `16,408.35 rec/s` / `59.750000 s` / `233,594,880 B` | `46.9663121 s` / `21,291.86 rec/s` / `46.171875 s` / `233,242,624 B` |
| Run 2 (`m1_2`) | `58.1734364 s` / `17,189.98 rec/s` / `57.218750 s` / `233,373,696 B` | `46.9504395 s` / `21,299.06 rec/s` / `46.281250 s` / `233,246,720 B` |
| Run 3 (`m1_3`) | `58.1692902 s` / `17,191.20 rec/s` / `57.375000 s` / `233,340,928 B` | `47.3703310 s` / `21,110.26 rec/s` / `46.640625 s` / `233,779,200 B` |

| Metric | Original | Optimized | Absolute Delta | % Change |
|---|---:|---:|---:|---:|
| Min wall time | `58.1692902 s` | `46.9504395 s` | `-11.2188507 s` | `-19.29%` |
| Max wall time | `60.9445675 s` | `47.3703310 s` | `-13.5742365 s` | `-22.27%` |
| Mean wall time | `59.0957647 s` | `47.0956942 s` | `-12.0000705 s` | `-20.31%` |
| **Median wall time** | `58.1734364 s` | `46.9663121 s` | `-11.2071243 s` | **`-19.27%`** |
| Runtime range | `2.7752773 s` | `0.4198915 s` | `-2.3553858 s` | — |
| Sample std dev (`s`, `CV`) | `1.6011115 s` (`2.71%`) | `0.2379748 s` (`0.51%`) | — | — |
| **Median throughput** | `17,189.98 rec/s` | `21,291.86 rec/s` | `+4,101.88 rec/s` | **`+23.86%`** |
| **Median total CPU** (`user / sys`) | `57.375000 s` (`50.34375 / 7.375`) | `46.281250 s` (`38.953125 / 7.328125`) | `-11.093750 s` | **`-19.34%`** |
| **Median peak working set** | `233,373,696 B` (`222.56 MiB`) | `233,246,720 B` (`222.44 MiB`) | `-126,976 B` | `-0.05%` |

### D. Repeated Local Warehouse Validation (`n = 3` Alternating Pairs)

Every run validated `18` manifests (`18` planned `COPY`s, `0` rejects, `0` executed statements), `38` objects (`1,710,000` raw + `200,000` CRM archive = `1,910,000` physical CSV data rows), and plan SHA-256 `b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1`.

| Tag | Wall (s) | Accepted (`rec/s`) | Physical (`rows/s`) | CPU `user / sys / total` (s) | Peak WSet (B / MiB) | Read / Write I/O (B) |
|---|---:|---:|---:|---:|---:|---:|
| `orig_1` | `13.2827857` | `128,738.06` | `143,795.14` | `11.906250 / 0.828125 / 12.734375` | `21,700,608` (`20.70`) | `342,244,762 / 526` |
| `orig_2` | `11.8114532` | `144,774.73` | `161,707.45` | `11.218750 / 0.421875 / 11.640625` | `21,860,352` (`20.85`) | `342,244,762 / 526` |
| `orig_3` | `11.4092592` | `149,878.27` | `167,407.89` | `10.531250 / 0.562500 / 11.093750` | `21,696,512` (`20.69`) | `342,244,762 / 526` |
| `opt_1` | `11.4808395` | `148,943.81` | `166,364.14` | `10.875000 / 0.468750 / 11.343750` | `21,098,496` (`20.12`) | `342,250,986 / 515` |
| `opt_2` | `11.1266341` | `153,685.30` | `171,660.18` | `10.500000 / 0.484375 / 10.984375` | `21,364,736` (`20.38`) | `342,250,986 / 515` |
| `opt_3` | `11.6581767` | `146,678.17` | `163,833.51` | `11.015625 / 0.468750 / 11.484375` | `21,291,008` (`20.30`) | `342,250,986 / 515` |

| Summary Metric | Original (Warehouse) | Optimized (Warehouse) | Absolute Delta | % Change |
|---|---:|---:|---:|---:|
| Min / Max wall time | `11.4092592 / 13.2827857 s` | `11.1266341 / 11.6581767 s` | `-0.2826 / -1.6246 s` | — |
| Mean wall time (`s`, `CV`) | `12.1678327 s` (`0.9863 s`, `8.11%`) | `11.4218834 s` (`0.2706 s`, `2.37%`) | `-0.7459493 s` | `-6.13%` |
| **Median wall time** | `11.8114532 s` | `11.4808395 s` | `-0.3306137 s` | **`-2.80%`** |
| **Median accepted throughput** | `144,774.73 rec/s` | `148,943.81 rec/s` | `+4,169.08 rec/s` | **`+2.88%`** |
| **Median physical CSV throughput** | `161,707.45 rows/s` | `166,364.14 rows/s` | `+4,656.69 rows/s` | **`+2.88%`** |
| **Median total CPU** (`user / sys`) | `11.640625 s` (`11.21875 / 0.5625`) | `11.343750 s` (`10.875 / 0.46875`) | `-0.296875 s` | **`-2.55%`** |
| **Median peak working set** | `21,700,608 B` (`20.70 MiB`) | `21,291,008 B` (`20.30 MiB`) | `-409,600 B` | **`-1.89%`** |
| Process Read / Write I/O | `342,244,762 / 526 B` | `342,250,986 / 515 B` | `+6,224 / -11 B` | `+0.00%` |

*(Note: Because `validate_staged_batches` execution time is dominated by single-threaded gzip inflate, UTF-8 decoding, and `csv.reader` parsing across `342.25 MB` of compressed files, the Original and Optimized warehouse runtime ranges overlap and `opt_3 = 11.6581767 s` ran slower than `orig_3 = 11.4092592 s`.)*

---

## 6. Scalability & Storage Analysis

- **Amortized fixed full-source verification vs per-row scaling**: At `10K` and `100K`, `verify_source()`'s two full passes over `5.67 GB` `2019-Oct.csv` generate `~11.34–11.40 GB` of Win32 read I/O on every run regardless of batch limit, leaving overall percentage gains modest (`-3.65%` at `10K`, `-1.12%` at `100K`; no separate unprofiled stage timers were collected beyond total subprocess wall time). As row count scales to `1M` and `10M`, fixed verification overhead amortizes (`10K -> 10M` throughput grows from `703.25` to `29,283.51 rec/s`), allowing Step 10.5 per-record savings (`re.Pattern`, pre-hashed occurrence-key state, positional CSV writing) to reduce wall time by `-19.27%` (median `1M`) and `-24.88%` (`10M`).
- **Bounded memory consumption**: Processing streams in `100,000`-record batches, keeping optimized peak working set bounded at `48.37 MiB` (`10K`), `162.63 MiB` (`100K`), `222.44 MiB` (`1M`), and `231.92 MiB` (`10M`), and `20.12–20.38 MiB` during `1.91M`-row warehouse validation.
- **Byte-identical storage outputs**: Deterministic gzip settings (`mtime=0`, default zlib compression) and positional column ordering preserve exact compressed output storage (`929,130 B` @ `10K`, `9,577,406 B` @ `100K`, `96,148,083 B` @ `1M`, `955,309,192 B` @ `10M`).

---

## 7. Correctness & Regression Verification Evidence

- **Automated tests**: `345` native Windows tests passed (`10.36 s` host verification after Step 10.5.5, reflecting `15` additional unit tests added to the `330`-test baseline; restricted agent sandbox execution fails `37` tests solely on Win32 `os.link` `PermissionError`, passing all `308` non-hardlink tests).
- **Workload & integrity accounting**:
  - `18` completed benchmark runs (`12` web scale sub-runs + `6` warehouse runs), all exiting `0` with `0` rejected records.
  - `26,220,000` cumulative web records across `264` web batches (`13,110,000` records / `132` batches / `178` parity checks per implementation) and **`356` historical parity checks** matched cleanly; because runs process overlapping prefixes of `2019-Oct.csv`, these are not unique records (maximum **`10,000,000` distinct source occurrences**).
  - Canonical `rees46/local_staging` (`59` files), historical `benchmarks/{100k,1m,10m}` directories, `2019-Oct.csv` SHA-256 (`fedd...`), and all `14` optimized file hashes matched identically before and after execution.
  - Warehouse validation confirmed digest `b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1` with `0` executed Snowflake statements.
- **Local vs warehouse scope**: All evidence reflects local Python ingestion, local dry-run warehouse validation, and offline SQLite/pytest suites—not end-to-end Snowflake cloud execution.

---

## 8. Resolved Execution Blockers

1. **Git LF-to-CRLF checkout mismatch (`benchmark_harness.py`)**: System Git (`core.autocrlf = true`) converted `777` LF line endings to CRLF in the detached baseline worktree (`32,691 B`, `286b4999...` vs main working tree `31,914 B`, `c2c3ea9b...`). Resolved in the external comparison runner by preserving physical SHA-256s as evidence and verifying exact normalized equality after `CRLF -> LF` replacement only.
2. **Python subprocess `sys.path[0]` failure (`warehouse_orig_1.log`)**: Launching a helper `.py` file located in `rees46/benchmarks/compare_10_5_6_*/` via `python -B <script_path>` placed the artifact directory on `sys.path[0]` instead of `cwd`, raising `ModuleNotFoundError: No module named 'src'`. Resolved by switching to `python -B -c ...` (matching Step 10.4.4 so `sys.path[0] == ""` resolves `cwd`), validating `wm.__file__`, and surfacing subprocess logs on failure.
3. **Windows sandbox `os.link` restrictions**: Sandboxed Python processes raise `PermissionError: [WinError 5] Access is denied` on `os.link` in `src/utils/storage.py`. Resolved by executing hardlink-dependent test suites and benchmarks cleanly in native unsandboxed Windows PowerShell without weakening sandbox boundaries.

---

## 9. Deferred Technical Debt & Limitations

- **Deferred Technical Debt (`TD-10.5-001`)**: `src/utils/lineage.py` contains a duplicate identical definition of `pos_batch_id`. Retained intentionally during Phase 10.5 closure so benchmarked production code remains unchanged; tracked for future cleanup.
- **Limitations**:
  - Measurements ran under **uncontrolled OS page caching** in sequential order; `process io_read_bytes` captures Win32 I/O manager transfers (including cached page reads) rather than physical disk reads.
  - Repetition counts are small (`n = 3` at `1M` and warehouse validation; `n = 1` paired runs at `10K`, `100K`, and `10M`); no statistical significance or confidence-interval claims are made.
  - CPU counters from Win32 `GetProcessTimes` quantize at `~15.625 ms` kernel ticks on one developer laptop (`Windows 11`, Python `3.13.9`).
  - No Snowflake warehouse loading, AWS S3 transfers, runtime `dbt run/build/test`, cost-saving, or production SLA claims are included.
