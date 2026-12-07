# TODO

## Published: Polars CPU performance release 1.5.0

- [x] Implement the core [1.5.0 development plan](POLARS_RELEASE_PLAN.md):
  updated dependencies, shared lazy queries, safe Parquet-only streaming
  `export_all()`, regressions and README/MkDocs documentation. Existing pandas
  and native Polars return contracts are preserved.
- [x] Retain Python 3.10 through Polars 2.0; use Polars 2.1 on Python 3.11+.
  Both local environments pass the full checkpoint suite and expanded export tests.
- [x] Build/audit the `1.5.0.dev0` candidate and record exploratory synthetic
  memory/timing measurements in `benchmarks/RESULTS.md`. Stable `dist/` was
  unchanged at that preview checkpoint.
- [x] Manual Windows/Python 3.12.11 and 3.13.5 checks: 570 source tests and
  43 installed-wheel export tests pass per version, with Polars 2.1.0.
- [x] Moody Agent supplied Linux/UCloud validation on 2026-11-23: bounded
  real-data parity (job `12474603`) and synthetic baseline/export-safety checks
  (job `12474725`) passed for the exact preview wheel. See the release plan
  for scope and artifact hash; these are not full-scale performance results.
- [x] Fix the layered benchmark's unsupported grouped argument with public
  base/AND/OR settings and add failing-first subprocess tests for all three APIs.
- [x] Prepare 1.5.0 version, installation links and release documentation.
- [x] Final stable verification on 2026-11-23: 573 source tests and 43
  installed-wheel export tests pass on each of Python 3.10-3.13; Ruff, Twine,
  dependency and package-content checks pass. `dist/` contains only audited
  1.5.0 wheel/sdist, committed locally as `9b6b703`; runtime/data bytes match
  the exact UCloud-tested preview. See the release plan for hashes/evidence.
- [x] User approved publication on 2026-11-23. Fast-forwarded/pushed `main`,
  tagged `82629f8` as `v1.5.0` and manually published the
  [latest stable GitHub release](https://github.com/CBS-HPC/moody-s_datahub/releases/tag/v1.5.0).
  Re-downloaded public wheel/sdist hashes and verified the GitHub source archive
  against the tag. Actions remain disabled; published tags were not moved.
- Controlled throughput and auto/prefiltered scan comparisons remain follow-up
  work; do not change the scan default or claim universal speed gains.
- GitHub Actions are disabled repository-wide by user request as of 2026-11-20.
  Keep them off; local tests/builds and manual release uploads replace CI.
- GPU acceleration is deferred by the user. No CUDA dependencies or GPU
  implementation belongs in this release.

## Urgent: package the confirmed 2025 ownership export

- [x] DSET-001: Export `Ownership History (Semi-Annual)` / `links_2025` to CBS
  SFTP. The CBS SFTP owner confirmed delivery on 2026-10-29. This supersedes
  the 2026-10-27 absence report; no independent live check was run here.
- [ ] DSET-002: Finish the metadata release. The user added `links_2025` to
  `data_products.xlsx`. Both dictionaries, date metadata and batch template
  now include it using the existing annual-link metadata, with regression
  tests and README/MkDocs updates. Release 1.4.14 packages these updates.
  Remaining: an authorized live check recording the export marker/path and
  the readable `links_2025` schema.
- [x] DSET-006: Published the 1.4.15 discovery fix on 2026-11-02 so
  unknown/superseded exports do not block unrelated non-interactive sessions.
  The consumer can release-sync, record `unresolved_exports` and rerun its
  blocked `links_2025` update. No live check or server deletion was run here;
  DSET-002 remains open until the authorized live check is reported.
- Confirm and record the provider's exact snapshot cutoff and revision policy.
  Do not rename `links_current` to `links_2025` or infer the snapshot's effective
  date from the export confirmation date. The package ships metadata, not the
  ownership records.

The living [dataset roadmap](ROADMAP.md) tracks these dependencies and the
ongoing checks needed to catch new, removed or changed datasets.

## Reliability follow-up validation

- Run a live DataHub/UCloud extraction and all-files profiling smoke test after
  the reliability release. Synthetic regression tests cannot prove remote
  permissions, scratch capacity, or production throughput.
- Benchmark bounded pandas CSV parsing against Polars on large selective
  BvD/date workloads, including peak memory and file-worker CPU budgets.
- Before supporting concurrent extractions, add owned partial download files,
  atomic completion/rename, and cache locking. A positive file size alone is
  not proof that another downloader has finished.
- Extend profiling drift checks to physical dtype changes, including empty
  Avro shards, and preflight remote scratch capacity without exposing records.
- Align duplicate-name tie behavior in the older `extra.fuzzy_match()` helper
  across sequential/parallel budgets, or deprecate it in favor of the indexed
  company matcher. The public `Sftp.search_company_names()` uses the newer path.
- Enable GitHub repository variable `PYPI_PUBLISH_ENABLED=true` only after
  configuring the PyPI trusted publisher. GitHub release-wheel delivery does
  not depend on PyPI publication.

## Replace `pysftp` with native `paramiko`

Goal: remove the brittle `pysftp` dependency and stop relying on the `paramiko==3.5.1` compatibility pin for runtime stability.

Security follow-up recorded 2026-11-23: GitHub Dependabot alert #2 remains open
for the low-severity [GHSA-r374-rxx8-8654 advisory](https://github.com/advisories/GHSA-r374-rxx8-8654)
about Paramiko SHA-1 support. The advisory affects versions below 5.0.0,
including the current 3.5.1 pin, and lists 5.0.0 as patched. Evaluate a fixed
Paramiko release as part of the transport migration rather than blindly
breaking `pysftp` compatibility. This issue is disclosed in the 1.5.0 release
notes; no dependency upgrade or alert dismissal was performed.

End-of-life review for 1.6.0 (2026-12-07): `pysftp` is unmaintained and is
the only end-of-life dependency left after dropping Python 3.10. Under the
End-of-Life Policy in AGENTS.md it must be replaced; the migration below was
too large to include in 1.6.0, so the `paramiko==3.5.1` pin and advisory
remain open and should be the priority for the next release.

Proposed approach:
- Add a small internal adapter layer, e.g. `src/moodys_datahub/sftp_backend.py`, that wraps `paramiko.SSHClient` and `open_sftp()`.
- Make the adapter expose the operations the package already uses:
  - `listdir`
  - `listdir_attr`
  - `stat`
  - `get`
  - `remove`
  - `exists`
  - `isdir`
  - context-manager enter/exit
- Refactor `src/moodys_datahub/connection.py` so `_connect()` returns the new adapter instead of `pysftp.Connection`.
- Remove `pysftp.CnOpts()` initialization from `_Connection.__init__()` and configure host key policy lazily when a remote connection is actually opened.
- Keep `local_repo` flows independent from remote-backend initialization so `Sftp(local_repo=...)` works without touching SFTP setup.
- Preserve current insecure-host-key behavior in the first migration step to avoid changing connection semantics during the backend swap.
- After parity is confirmed, remove `pysftp` from `pyproject.toml`.

Suggested test scope:
- mocked `_connect()` parity tests for `tables_available()`, `_get_file()`, `_recursive_collect()`, `_delete_files()`, and `_delete_folders()`
- local-repo initialization test proving no remote backend is touched
- one integration smoke test against a real SFTP target or a disposable test server

## Real-data benchmarking

Goal: validate that the pandas/Polars backend split improves real workloads and does not change results.

Benchmark scope:
- Large exact `bvd_list` lookups
- Prefix/country-code BvD lookups
- `search_company_names()` on representative firm-name inputs
- `search_bvd_changes()` on realistic change-history tables

Benchmark method:
- Run the same workload through `pandas_all()`, `process_all(engine="auto")`, and `polars_all()` where supported.
- Capture:
  - elapsed wall-clock time
  - peak memory
  - row counts
  - key output parity checks
- Record dataset shape for each run:
  - file count
  - file format
  - row count
  - selected columns
  - filter type

Output format:
- Store results in a simple markdown or CSV benchmark report under the repo root or `docs/`.
- Include a short conclusion on where Polars is materially better and where pandas should remain the default.
