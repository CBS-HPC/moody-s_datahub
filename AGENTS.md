# AGENTS.md

Guidance for AI/coding agents working in this repository.

## Project Overview

`moodys_datahub` is a Python package for selecting, downloading, and processing
Moody's DataHub exports over SFTP. The public API is centered on
`moodys_datahub.Sftp`.

Main source files:

- `src/moodys_datahub/tools.py`: public `Sftp` class and helper workflows.
- `src/moodys_datahub/company_country.py`: country-aware company matching.
- `src/moodys_datahub/process.py`: filtering, pandas/Polars processing, downloads.
- `src/moodys_datahub/export.py`: file-only streaming Parquet export and preflight.
- `src/moodys_datahub/preflight.py`: dry-run/preflight report helpers.
- `src/moodys_datahub/selection.py`: data product/table/path selection.
- `src/moodys_datahub/connection.py`: SFTP connection and export discovery.
- `src/moodys_datahub/utils.py`: file readers, writers, filters, parallel helpers.
- `src/moodys_datahub/load_data.py`: packaged metadata loaders.

## Working Rules

- Preserve the existing public API unless the user explicitly asks for a
  breaking change.
- Prefer small, focused commits. Avoid mixing data workbook updates, release
  builds, docs, and code changes unless the user asks for a release commit.
- Do not revert user changes in a dirty worktree.
- Avoid destructive git commands such as `git reset --hard` or checkout-based
  reverts unless explicitly requested.
- Use ASCII for new text unless the edited file already requires Unicode.

## End-of-Life Policy

This project phases out end-of-life (EOL) dependencies:

- Drop a Python version in the first release after it reaches end-of-life
  (python.org status page). Python 3.9 was dropped in 1.4.14 and Python 3.10
  in 1.6.0; Python 3.11 reaches end-of-life in October 2027.
- Do not keep compatibility lines whose only purpose is to support an EOL
  Python or an EOL or unmaintained dependency version.
- Replace unmaintained dependencies rather than pinning around them. Known
  exception still to retire: `pysftp` is unmaintained and forces the
  `paramiko==3.5.1` pin and its open security advisory; replace it with
  native Paramiko.
- When dropping support, update `requires-python`, classifiers, Ruff
  `target-version`, the retained CI matrix, README/MkDocs requirements and
  this file together, and record it under "Removed" in CHANGELOG with the EOL
  date. Earlier releases stay available for users who cannot upgrade.
- Review EOL status before every release.

## Environment and Tests

Use a uv-managed virtual environment inside the project, not conda. Both
`.venv/` and `.venv-local/` are git-ignored; never commit an environment.

```powershell
uv venv .venv --python 3.13
uv pip install --python .venv\Scripts\python.exe --link-mode=copy -r pyproject.toml --extra dev
.venv\Scripts\activate
$env:PYTHONPATH = "src"
python -m pytest -q
```

The checkout lives in OneDrive: use `--link-mode=copy`, and if an existing
`.venv` is a cloud-only placeholder that will not open, create `.venv-local`
instead rather than deleting it. OneDrive can also delay git writes; if a
commit fails to append `.git/logs/HEAD`, retry with
`git -c windows.appendAtomically=false commit ...` instead of changing config.

Useful focused checks:

```powershell
python -m py_compile src/moodys_datahub/process.py src/moodys_datahub/tools.py
python -m pytest tests/test_process_and_tools.py -q
python -m pytest tests/test_metadata_selection_connection.py -q
```

Build and package checks:

```powershell
python -m build
python -m twine check dist/*
```

## Release Procedure

GitHub Actions were disabled repository-wide on 2026-11-20 at the user's
request to avoid CI costs. Do not re-enable them without explicit approval.
Workflow files are retained for reference, but checks/builds must run locally
or on approved user-provided compute. Upload release assets manually; the
release-triggered build/upload/PyPI workflow will not run while Actions are off.

For a stable release:

1. Check end-of-life status first (see End-of-Life Policy): Python versions
   in `requires-python`, pinned or capped dependencies, and unmaintained
   packages. Drop or replace anything end-of-life in this release, or record
   why it cannot be done yet. Report the result to the user before publishing.
2. Update `pyproject.toml` version.
3. Update wheel links in `README.md` and MkDocs markdown pages.
4. Rebuild `dist/` from a clean working tree.
5. Run tests and `twine check`, including the oldest supported Python.
6. Commit release changes.
7. Push `main`.
8. Create and push the release tag, e.g. `v1.2.0`.
9. Create the GitHub release and attach both wheel and sdist.

Do not move a published tag unless the user explicitly approves it. If a tag is
moved, verify the release source archive and attached assets still match the
intended release.

## Documentation

Docs exist in both:

- `README.md`: concise project overview, install, main workflows.
- `mkdocs/`: documentation source pages used for the GitHub Pages docs.

When changing user-facing behavior, update both README and MkDocs markdown
pages where relevant. The notebooks in `mkdocs/*.ipynb` may contain older
examples; update them only when the user asks or when they are the source of a
published page.

Important MkDocs pages:

- `mkdocs/moody-s datahub.md`: overview.
- `mkdocs/how_to_get_started.md`: getting-started walkthrough.
- `mkdocs/api_reference.md`: public API reference.
- `mkdocs/reference.md`: compatibility reference page.

## Dataset Availability Maintenance

- Track reported dataset additions/removals and export requests in `ROADMAP.md`
  and keep urgent dependencies visible in `TODO.md`.
- Before a metadata release, review unresolved availability items and record
  the evidence/date of the latest inventory check. Do not imply a live check
  occurred if it was not performed.
- Confirm a new CBS SFTP export before marking its tables as available in
  packaged metadata. Metadata updates do not create or synchronize server data.
- Keep provider publication, CBS export/version and package release dates
  separate. Never infer a historical snapshot from `links_current` alone.
- Preserve broad dictionary coverage and intentional consumer scope approvals;
  do not blindly replace them with the current licensed inventory.

## Packaged Data Files

Packaged resources live in `src/moodys_datahub/data`.

Files included in the wheel are configured in `pyproject.toml` under
`[tool.setuptools.package-data]`:

- `bvd_numbers.txt`: example/template BvD list for batch workflows.
- `country_codes.xlsx`: country-code metadata for BvD prefix/country lookup.
- `data_dict.xlsx`: broad packaged DataHub data dictionary used by
  `search_dictionary()`. It may include products that are not licensed or
  available in the current SFTP export.
- `data_products.xlsx`: known DataHub product metadata.
- `date_cols.xlsx`: known date columns used by date helpers.
- `products.xlsx`: batch-search template used by `batch_bvd_search()`.

`data_dict_available.xlsx` provides a repository overview of the data products
available to the current setup/license. It is intentionally excluded by
`MANIFEST.in`. Do not assume it ships in the wheel unless packaging rules are
changed deliberately.

## Behavior Notes

- CBS defaults use the Parquet SFTP service only. Do not restore the retired CSV
  account fallback or its catalog rows. This does not remove CSV readers,
  processing functions, CSV output or custom SFTP support.
- `paramiko==3.5.1` is pinned because `pysftp` is incompatible with newer
  Paramiko releases. Long-term, replacing `pysftp` with native Paramiko is the
  preferred fix.
- `Sftp(interactive=False)` should not launch widget prompts. Missing choices
  should fail explicitly or be reported through dry-run preflight.
- `Sftp(offline=True)` must not connect to SFTP during construction. Packaged
  metadata helpers such as `search_dictionary()`, `table_dates()`, and
  `search_country_codes()` should work without credentials.
- `Sftp(download_root=...)` controls the root for downloaded remote files. If it
  is not set, the default remains `Data Products/<data_product>/<table>`.
- `Sftp(output_root=...)` controls the root for auto-generated processed
  outputs. It must only affect calls where `destination=None`; explicit
  `destination` values take precedence.
- `process_all(dry_run=True)` and `download_all(dry_run=True)` must not
  download, process, save, delete, spawn worker pools, or open widgets.
- `process_all()` always returns pandas output. `polars_all()` is the explicit
  native Polars path.
- `export_all()` streams Parquet to one new Parquet file, returns paths and
  leaves `dfs` unchanged. Its explicit destination is a final filename, not a
  prefix. It retains all inputs, rejects pandas-only queries and never overwrites
  outputs. Atomic publication requires hard links; do not add a copy/replace
  fallback that exposes partial data or replaces another extraction's output.
- `export_all(dry_run=True)` must not download, collect records, write, delete,
  create folders, spawn pools or prompt. Local schema reads are allowed.
- The package requires Python 3.11+ and Polars >=2.1,<3; Python 3.10 support
  ended in 1.6.0. `num_workers` does not resize Polars' process-wide native pool;
  set `POLARS_MAX_THREADS` before import and test budgets in fresh subprocesses.
- String queries and pandas callables belong on the pandas path.

## Common Pitfalls

- Do not include `mkdocs/`, `tests/`, or `data_dict_available.xlsx` in release
  distributions unless the packaging policy changes.
- Rebuild `dist/` after any code, README, package-data, or version change that
  affects a release.
- If changing BvD filtering, test both pandas and Polars paths, including
  multi-column and layered `AND_bvd_list` / `OR_bvd_list` cases.
- If changing country-aware company matching, test single-country and
  per-name country selection, unknown prefixes, and both processing paths.
- If changing `bvd_list` validation, test both strict non-interactive mode and
  `allow_invalid_bvd_ids=True`.
- If changing download logic, test default `Data Products/...` behavior and
  custom `download_root`.
- If changing output path logic, test generated destinations with `output_root`
  and explicit `destination` precedence.
- If changing non-interactive behavior, verify both `interactive=True` notebook
  flow and `interactive=False` script flow.
