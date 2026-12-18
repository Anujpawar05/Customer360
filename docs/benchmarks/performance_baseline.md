# Customer360 — Pre-Optimization Performance Baseline

Official local pre-optimization benchmark and profiling baseline prior to Phase 10.5 performance work.

---

## 1. Benchmark Environment & Scope

- **Host OS**: Windows 11, build `10.0.26300` (`Windows-11-10.0.26300-SP0`, AMD64)
- **Processor**: `12th Gen Intel(R) Core(TM) i5-12450HX` (`8` physical cores, `12` logical CPUs)
- **Memory**: `16,873,545,728` bytes (`15.71 GiB`)
- **Python / Telemetry**: Python `3.13.9` (`D:\Anaconda\python.exe`), `psutil 7.0.0`, native Win32 handle counters (`GetProcessTimes`, `K32GetProcessMemoryInfo`, `GetProcessIoCounters`)
- **Ingestion batch size**: `100,000` records
- **Web source dataset**: REES46 `2019-Oct.csv` (`5,668,612,855` bytes; SHA-256 `fedd938409b5f836ec89b39c861b13dad99fc7cd9beb1fddd97a2d50488b5b80`)
- **Baseline production commit**: `edb99103049b98549098124c1b913dba481ee156`
- **Cache conditions**: Uncontrolled OS page cache (`uncontrolled_os_page_cache`); runs executed sequentially (`10K -> 100K -> 1M -> 10M`), so later runs benefited from warm OS page caching on `2019-Oct.csv`
- **Execution scope**: Local Python ingestion, local warehouse manifest/object planning, and local offline container orchestration only; AWS, Snowflake, and runtime `dbt run`/`build`/`test` remain deferred

---

## 2. Full Web Ingestion Scalability Benchmark

Source artifacts: `rees46/benchmarks/session_20261218T115341Z_f54c56/benchmark_results.json` and `benchmark_summary.csv`.

- **Total benchmark harness duration**: `678.2729` seconds
- **Quality gate**: All four scaling runs exited `0` with **`0` rejected records**
- **Workload accounting**: Sequential overlapping prefix runs (`10K + 100K + 1M + 10M`) processed `11,110,000` cumulative records, representing **at most `10,000,000` distinct source occurrences** (not `11,110,000` unique events)
- **Historical parity checks**: `136` total batch checksum parity comparisons matched across preserved historical outputs (`1` + `3` + `21` + `111`), and all `59` canonical `rees46/local_staging` files matched identically before and after execution (`before_count = 59`, `after_count = 59`)
- **Disk preflight**: `242,610,872,320` bytes available on `D:\`; estimated requirement `3,039,122,956` bytes (`committed 1,166,550,000` B + `peak temp 1,050,000,000` B + `headroom 822,572,956` B; heuristic, not a guaranteed upper bound)

### Runtime, Throughput, CPU & Memory

| Scale | Batches | Accepted / Rejected | Wall Time (s) | Throughput (rec/s) | Peak Working Set (B) | Peak Sampled RSS (B) | User / System CPU (s) | Avg CPU (1-core / All-CPU) | Peak Sampled CPU (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **10K** | 1 | 10,000 / 0 | 14.8246 | 674.55 | 50,032,640 | 50,032,640 | 8.6719 / 5.8594 | 98.02% / 8.17% | 145.0% |
| **100K** | 1 | 100,000 / 0 | 19.3737 | 5,161.63 | 169,504,768 | 169,500,672 | 12.3438 / 6.2500 | 95.97% / 8.00% | 152.4% |
| **1M** | 10 | 1,000,000 / 0 | 66.5587 | 15,024.33 | 232,960,000 | 231,378,944 | 55.9375 / 8.7031 | 97.12% / 8.09% | 126.5% |
| **10M** | 100 | 10,000,000 / 0 | 484.6585 | 20,633.08 | 243,785,728 | 243,785,728 | 447.1406 / 24.7656 | 97.37% / 8.11% | 126.7% |

*(Exact recorded wall times: `14.8246349 s`, `19.3737306 s`, `66.5586978 s`, `484.6585027 s`; Win32 `GetProcessTimes` quantizes CPU time at `~15.625 ms` kernel ticks.)*

### Storage, I/O & Compression

| Scale | Process Read I/O (B) | Process Write I/O (B) | Input Prefix CSV (B) | Serialized Uncompressed CSV (B) | Compressed Data (B) | Total Output Storage (B) | Ratio vs Serialized | Ratio vs Input Prefix | Historical Parity Checks |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **10K** | 11,344,362,247 | 929,244 | 1,335,786 | 4,359,930 | 928,087 | 929,130 | 4.6978x | 1.4395x | 1 |
| **100K** | 11,399,682,287 | 9,577,522 | 13,352,959 | 43,786,234 | 9,576,358 | 9,577,406 | 4.5723x | 1.3944x | 3 |
| **1M** | 11,952,743,794 | 96,148,204 | 133,570,257 | 439,769,124 | 96,137,557 | 96,148,083 | 4.5744x | 1.3894x | 21 |
| **10M** | 17,450,654,964 | 955,309,317 | 1,335,767,592 | 4,417,239,451 | 955,203,715 | 955,309,192 | 4.6244x | 1.3984x | 111 |

- **Fixed-cost behavior**: Every run reads `2019-Oct.csv` (`5.67 GB`) twice during source verification (`~11.34 GB` baseline read I/O even at `10K`), explaining why wall time moves only `+4.55 s` from `10K` (`14.82 s`) to `100K` (`19.37 s`) before scaling linearly per batch at `1M` and `10M`.
- **Widened CSV vs raw input**: Serialized `RAW_FIELDS` adds lineage/metadata columns (`18` columns vs `9` input columns, `~3.3x` raw CSV expansion), yielding `~4.6x` compression against serialized CSV and `~1.4x` net compression against original source bytes.

---

## 3. Warehouse Validation & Historical Orchestration Baselines

Local warehouse validation (`src.orchestration.local_validation.validate_staged_batches` in `LOCAL_DRY_RUN` mode at cutoff `2026-12-17T15:24:57.387293Z`) is a separate read-only workload over committed `rees46/local_staging` artifacts (`warehouse_statements_executed = 0`):

| Metric | Local Host Subprocess (`validate_staged_batches`) |
|---|---|
| Manifests / Data Objects validated | `18` manifests / `38` objects (`59` canonical files unchanged before & after) |
| Accepted / Rejected records | `1,710,000` accepted / `0` rejected |
| Plan SHA-256 | `b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1` |
| Wall-clock time | `13.088708` seconds |
| Throughput | `130,646.97` records/s |
| Peak working set / Sampled RSS | `21,426,176` bytes (`20.43 MiB`) / `21,426,176` bytes (`208` samples) |
| CPU time (User / Sys / Total) | `12.3125 s` / `0.453125 s` / `12.765625 s` |
| Avg CPU utilization | `97.53%` (1-core) / `8.13%` (12-CPU host) |
| Process Read / Write I/O | `342,246,246` bytes (`3,672` ops) / `422` bytes (`1` op; temp log only) |

### Historical Airflow Dry-Run Orchestration Evidence (Distinct Workload)

Reused from the verified Step 10.3.2 Docker Airflow recovery execution (not re-run during Step 10.4):

- **Total Airflow DAG runtime**: `32.44` seconds (`customer360_batch_pipeline`, `LocalExecutor`)
  - `preflight`: `0.79 s`
  - `validate_staged_batches`: `20.10 s` (includes Docker container task startup/XCom overhead vs `13.09 s` bare-metal Python)
  - `parse_transformations`: `8.98 s` (`dbt parse --target offline`)
  - `confirm_dry_run`: `0.30 s`

---

## 4. `cProfile` Profiling Evidence

Profiler runs introduce instrumentation overhead proportional to Python call counts; profiled durations are **not** directly comparable to unprofiled wall-clock benchmark runs, and nested cumulative timings must **not** be summed.

### A. 1M Web Ingestion Profile

Artifact: `rees46/benchmarks/profile_1m_20261218T121340Z_76ed45/web_ingestion_1m.prof`

- **Profiled runtime**: **`96.247` seconds** across **`100,842,176` function calls** (`100,824,586` primitive calls), vs `66.559 s` unprofiled (profiler call overhead `~29.7 s`).

| Function | `ncalls` | Internal (`tottime` s) | Cumulative (`cumtime` s) | Notes (nested hierarchy — do not sum `cumtime`) |
|---|---:|---:|---:|---|
| `web_pipeline.py:run_web_ingestion` | 1 | 0.367 | **96.247** | Full 1M orchestration loop |
| `web_publisher.py:publish_web_batch` | 10 | 0.549 | **72.119** | Validation + routing + serialization + gzip + batch publish |
| `storage.py:write_gzip_csv` | 20 | 0.740 | **43.101** | `DictWriter` + UTF-8 encoding + gzip compression + digest |
| `csv.py:DictWriter.writerow` (`csv.py:225`) | 1,000,020 | 0.837 | 33.077 | Includes `_dict_to_list`, `dict.get` (`18M` calls), `_csv.writer.writerow` (`8.843 s` internal) |
| `web_router.py:route_web_batch` | 10 | 1.514 | 23.156 | Calls `validate_web_row` (`1M` times) & builds enriched dicts |
| `web_contract.py:validate_web_row` | 1,000,000 | **8.601** | **21.406** | `datetime.fromisoformat`, regex IDs/UUID, `Decimal`, `.strip()` |
| `web_reader.py:read_web_batches` | 11 | 3.140 | 16.516 | Reads `1M` CSV rows; calls `verify_source` once + `web_occurrence_key` `1M` times |
| `web_reader.py:verify_source` | 2 | 0.974 | **13.831** | `2 x 5.67 GB` SHA-256 passes (`hashlib._hashlib.HASH.update`: `8.383 s` internal across `3,292` calls; `BufferedReader.read`: `4.818 s` internal) |
| `zlib.Compress.compress` | 17,560 | **11.845** | 11.845 | Internal C zlib compression (`12.601 s` cum via `gzip.py:write`) |
| `re.fullmatch` (`re/__init__.py:169`) | 5,000,060 | 3.983 | 11.300 | Invoked per row (`3M` in `validate_web_row`, `2M` in `web_occurrence_key`), triggering `6,000,060` `re._compile` calls (`5.076 s` cum) |
| `lineage.py:web_occurrence_key` | 2,000,000 | 3.198 | **11.194** | Called once per row in `web_reader` and re-verified per row in `web_publisher` |
| `web_serializer.py:serialize_accepted` | 1,000,000 | 3.169 | **8.666** | Dict merging + `get_metadata` (`1.310 s`) + `json.dumps(warnings)` (`3.658 s` via `encode`) |
| `storage.py:publish_object` | 60 | 0.000 | 0.454 | `os.link` + `verify_object` |
| `storage.py:fingerprint` | 120 | 0.001 | **0.399** | Compressed `.csv.gz` object hashing |

### B. `LOCAL_DRY_RUN` Warehouse Validation Profile

Artifact: `rees46/benchmarks/profile_20261218T121046Z_620ae7/warehouse_validation.prof`

- **Profiled runtime**: **`14.845` seconds** across **`9,506,072` function calls** (`9,505,531` primitive calls), vs `13.089 s` unprofiled (profiler overhead `~1.76 s`).

| Function | `ncalls` | Internal (`tottime` s) | Cumulative (`cumtime` s) | Notes |
|---|---:|---:|---:|---|
| `local_validation.py:validate_staged_batches` | 1 | 0.000 | **14.845** | Root dry-run planning & integrity validation |
| `warehouse_planner.py:build_load_plan` | 1 | 0.000 | 14.833 | Copy template parse + manifest scan |
| `warehouse_manifest.py:validate_manifest` | 18 | 0.001 | 14.827 | Manifest JSON, lineage, count & object validation |
| `warehouse_manifest.py:validate_object` | 38 | **9.618** | **14.807** | Python CSV row loop (`1,910,360` `require()` = `0.204 s`, `4,331,288` `len()` = `0.582 s`, `2,012,118` `gzip.closed` = `0.304 s`) across `1.71M` raw + `200K` CRM archive rows |
| `gzip.py:read1` / `BufferedReader.read1` / `_compression.readinto` | 101,776 | 0.551 | 3.804 | Streaming buffered decompression overhead |
| `zlib._ZlibDecompressor.decompress` | 101,738 | **2.415** | 2.415 | C-level inflate |
| `storage.py:fingerprint` | 38 | 0.000 | **0.164** | SHA-256 verification of all `38` compressed `.csv.gz` objects (`1.1%` of runtime) |

---

## 5. Approved Phase 10.5 Optimization Direction

The following scoped, architecture-compatible candidates are approved for investigation/implementation in Phase 10.5 (without implementing optimizations here):

1. **Precompiled regex & invariant validation**: Replace dynamic `re.fullmatch(...)` / `re.search(...)` calls per row in `validate_web_row` with module-level compiled `re.Pattern` constants and lightweight checks while maintaining identical error/warning classification.
2. **Occurrence-key efficiency without weakening independent lineage checks**: Avoid redundant per-row SHA-256 hex-regex revalidation of invariant batch checksums inside `web_occurrence_key` while keeping independent lineage verification intact between reader and publisher.
3. **CSV serialization efficiency with exact byte-level parity**: Eliminate `csv.DictWriter` per-row dict packing (`_dict_to_list` + `18M` `dict.get` calls) in favor of positional row tuples matching exact column order, quoting, and line endings (`\n`), verified byte-for-byte against historical `.csv.gz` SHA-256 outputs.
4. **Minimal warehouse row-validation loop improvements**: Remove `1.91M` redundant per-row `require()` call frames inside `validate_object` via inline width checks while retaining full CSV column-width and physical row-count guarantees.
5. **Empty warning serialization & avoidable dictionary allocations**: Fast-path empty `warnings` (`"[]"`) and trim redundant dict copies across `route_web_batch` / `serialize_accepted` / `get_metadata`.

**Non-negotiable retention rules**:
- Retain both `verify_source()` full-source SHA-256 hashes (`13.831 s` on 1M profiled), `verify_object` integrity verification, deterministic gzip settings (`mtime=0`, default zlib compression), and atomic hardlink/manifest-last publication guarantees.
- Defer multiprocessing and architectural changes.

---

## 6. Recovery Evidence (`session_20261218T113927Z_bb7ffa`)

During an interrupted benchmark run (`rees46/benchmarks/session_20261218T113927Z_bb7ffa`), a `KeyboardInterrupt` occurred inside `gzip.py` (`_write_raw`) during the `1M` run after `10K` (`15.29 s`, `929,130` B) and `100K` (`20.45 s`, `9,577,406` B) had committed cleanly (the interrupt initiator was not investigated or established):

- `_terminate_child_safely` and `web_pipeline`'s `TemporaryDirectory` cleaned up all temporary compressed artifacts cleanly (`outputs/1m` left with `0` files, `0` bytes, `0` temp dirs).
- Zero orphan `benchmark_harness` or `web_pipeline` processes remained active (`psutil.process_iter` access-denied count `0`).
- All `59` canonical files in `rees46/local_staging` (`18` manifests, `38` objects, `1,710,000` accepted records, `0` rejected, `checkpoints/crm.json`) remained valid and byte-identical.

---

## 7. Reproducibility Commands & Limitations

### Reproduction Commands (Unsandboxed Host PowerShell)

```powershell
Set-Location -LiteralPath 'D:\Projects\Customer_360'

# 1. Full unit + integration regression suite
& 'D:\Anaconda\python.exe' -B -m pytest -p no:cacheprovider tests -q

# 2. Full four-level external ingestion benchmark (10K, 100K, 1M, 10M)
& 'D:\Anaconda\python.exe' -B -m src.validation.benchmark_harness

# 3. Read-only warehouse planning validation
& 'D:\Anaconda\python.exe' -B -c "import json; from src.orchestration.local_validation import validate_staged_batches; print(json.dumps(validate_staged_batches({'mode':'LOCAL_DRY_RUN','identity_knowledge_cutoff_utc':'2026-12-17T15:24:57.387293Z'}), sort_keys=True))"
```

### Methodological Limitations & Workload Distinction

- **Single-run & uncontrolled page cache**: Metrics reflect single-session sequential executions on a developer laptop under `uncontrolled_os_page_cache`; variance across repeated runs and cold-cache disk throughput were not measured.
- **Profiler overhead**: `cProfile` instruments every Python call (`100.84M` calls for 1M web ingestion; `9.51M` calls for warehouse validation), inflating Python-heavy loops disproportionately relative to unprofiled runs.
- **Strict workload separation**: Local web ingestion (`66.56 s` @ 1M / `484.66 s` @ 10M), local warehouse planning validation (`13.09 s` @ 1.71M), historical Docker Airflow dry-run orchestration (`32.44 s`), and live cloud execution (**deferred**: AWS S3, Snowflake `COPY INTO` / `MERGE` / queries, and runtime `dbt run`/`build`/`test`) are distinct workloads and must not be equated or extrapolated as cloud acceptance.
