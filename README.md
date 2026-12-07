# Moody's Datahub

`moodys_datahub` is a Python package for selecting, downloading, and processing
Moody's DataHub exports over SFTP. It is designed for large table exports and
supports parallel download and processing workflows for CSV, Parquet, ORC, and
Avro datasets.

## Main functionality

The package is built around the `Sftp` class and supports the main DataHub
workflow end to end:

- connect to a Moody's DataHub SFTP server or a local export repository
- inspect available data products and tables
- select a product, table, and output columns
- filter by layered BvD clauses, exact BvD ID lists, country-code prefixes, and time periods
- download missing files to a local cache
- process large exports with an explicit pandas pipeline, an explicit Polars
  pipeline, or an auto-selecting wrapper that returns pandas
- run helper workflows such as indexed RapidFuzz company-name matching, BvD
  change tracking, and Orbis-to-DataHub column mapping

## Typical workflow

### Interactive notebook workflow

```python
from moodys_datahub import Sftp

SFTP = Sftp(privatekey="user_provided-ssh-key.pem")
SFTP.select_data()
SFTP.define_options()
SFTP.select_columns()
SFTP.bvd_list = ["DK28505116", "SE5567031702"]

df, files = SFTP.process_all()
```

### Direct setup workflow

```python
from moodys_datahub import Sftp

SFTP = Sftp(privatekey="user_provided-ssh-key.pem")
SFTP.set_data_product = "Firmographics (Monthly)"
SFTP.set_table = "bvd_id_and_name"
SFTP.select_cols = ["bvd_id_number", "name"]
SFTP.bvd_list = ["DK28505116", "SE5567031702"]

df, files = SFTP.polars_all()
```

Use `select_data()` when you want the interactive widget-based flow in notebook
environments. Use `set_data_product` and `set_table` when you want a fully
scripted workflow.

For batch jobs, disable interactive prompts and set a download cache root:

```python
SFTP = Sftp(
    privatekey="user_provided-ssh-key.pem",
    interactive=False,
    server_cleanup=False,
    download_root="/scratch/moody_datahub",
    output_root="/scratch/moody_results",
)
SFTP.set_data_product = "Firmographics (Monthly)"
SFTP.set_table = "bvd_id_and_name"

report = SFTP.process_all(dry_run=True)
if report.ok:
    df, files = SFTP.process_all()
```

When `download_root` is not set, downloaded files use the existing default
relative path: `Data Products/<data_product>/<table>`. When it is set, only the
root is replaced: `<download_root>/<data_product>/<table>`.

When the selected export has a timestamp, its product folder includes
`_exported YYYY-MM-DD_HH-MM-SS` to keep export versions separate. You can
inspect a source file's planned cache path before downloading it:

```python
from pathlib import Path

cache_file = Path(SFTP.resolve_cache_file(SFTP.remote_files[0]))
print(cache_file, cache_file.is_file())
```

`resolve_cache_file()` returns an absolute path without creating directories,
downloading, or changing selection. Existing explicit local files and a
configured `local_path` take precedence. Without either, select a remote
product and table first; incomplete selection raises a clear `ValueError`.
File existence alone does not verify download completeness or integrity.

Since 1.6.0, a download with one effective worker runs without
a worker pool. To try bounded I/O threads before a large extraction, explicitly
stage its selected files:

```python
SFTP.download_all(num_workers=4, async_mode=False, pool_method="threading")
```

Each transfer opens its own SFTP connection. Setting
`SFTP.pool_method = "threading"` makes threads the session default instead,
including the downloads that `polars_all()` and `export_all()` start
internally. Otherwise multi-worker downloads keep the existing platform
backend. `num_workers` does not control Polars' native scan threads. Do not run
overlapping calls against the same download cache.

Automatic download worker counts use CPU affinity and any Linux cgroup v2 CPU
quota. Pandas file processing also uses the lower of host RAM and the cgroup
v2 memory limit for its memory-based worker count. Explicit `num_workers`
values keep their existing behavior. These heuristics do not guarantee a
memory ceiling.

When `output_root` is set, auto-generated processed outputs are written below
that root. Explicit `destination` values in `process_all()` still take
precedence and keep the existing behavior.

Packaged dictionary metadata is preferred for column definitions. If it is not
available for a selected table, column selection, BvD column resolution, and
an explicitly named `time_period` date column can inspect the first source
file instead. CSV, Parquet, ORC, Avro, and Excel schemas are supported; columns
found this way have no packaged definitions.

For local source files, `dry_run=True` also validates selected and filter
columns against the source schema. It never downloads remote files merely to
inspect their schema, and reports a warning when that validation is deferred.

### Ownership History: `links_2025`

The CBS SFTP owner confirmed on 2026-10-29 that `links_2025` has been exported
under `Ownership History (Semi-Annual)`. The source `data_products.xlsx` catalog
now lists `entities`, `links_2007` through `links_2025`, and `links_current`:
19 year-named link tables, one current link table and one entities table.
Release 1.4.14 is the first release that includes this catalog update.

Both dictionary workbooks include `links_2025` in the shared ownership-link
schema, preserving existing definitions, types and remarks. Date metadata
includes `information_date`, and new batch-search templates include both
`subsidiary_bvd_id` and `shareholder_bvd_id` for this table. Existing customized
batch workbooks are not automatically expanded.

Use a fresh session's `tables_available()` inventory to select the exact table
and export. See the [2025 ownership selection example](mkdocs/how_to_get_started.md#select-the-2025-ownership-history-table).
`links_current` remains a separate, changing table, not a substitute for
`links_2025`. The provider's exact snapshot cutoff and revision policy still
need confirmation; the export confirmation date is not the snapshot date.

### Unresolved exports in batch jobs

Since 1.4.15, `Sftp(interactive=False)` skips exports whose product identity
cannot be verified, rather than blocking every session. Discovery emits one
`RuntimeWarning` and exposes the skipped exports through `unresolved_exports`.
Include this JSON-serializable metadata in a run manifest:

```python
manifest = {"unresolved_exports": SFTP.unresolved_exports}
```

Each entry contains `top_level_directory`, `candidate_products` and `tables`.
The list is empty when nothing was skipped; candidate/table lists can also be
empty for an incomplete export. Candidates are guesses, even when there is
only one. Known, unambiguous products remain selectable, including when an
unverified candidate happens to share their name. Consumers requiring strict
inventory approval should review the diagnostics before extracting records.

Selecting an unresolved product, table or remote path still raises `ValueError`.
Use interactive confirmation or start a fresh session with an explicitly
verified `data_product_template` mapping to resolve identities. The returned
diagnostics are copies; editing them does not authorize an export. Cached
inventory calls, including `tables_available(reset=True)`, retain the report
without repeating the warning and do not refresh the server inventory.
Skipped exports are excluded from automatic cleanup. Authentication, network
and invalid-marker errors are not suppressed. Interactive discovery is unchanged.

### File safety and validation

Explicit existing local inputs are read as supplied: they are not replaced
because a selected remote file has the same name but a different size. Read
errors preserve source files and sibling folders. Managed downloads still
validate non-empty content and remote size when available; `delete_files=True`
can remove managed inputs after successful processing.

Every requested file must resolve. Mixed local paths and cache/remote filenames
are supported, but unknown inputs raise rather than silently returning a partial
dataset. Invalid non-interactive product/table selections also raise. Rejected
`bvd_list` or `time_period` assignments preserve the previous valid filter.

All-files profiling preserves preexisting source/cache files and cleans only
files staged by that scan, including on failure. Discovery uses its own temporary
marker download and does not delete remote markers; `server_cleanup=False`
disables the separate export cleanup workflow.

Dry-run reports validate paths and backend choice without network calls, worker
pools, directory creation, or selection prompts. They cannot verify remote
schemas or current remote file sizes without connecting. A local-only extraction
with no table selection uses `<output_root>/<timestamp>_output` unless an explicit
`destination` is supplied.

The pandas CSV fallback parses logical records in bounded batches within each
file worker, without nested parser pools. It retains quoted multiline records,
headers, and final/remainder rows. `num_workers` is an upper worker budget, not a
promise to use every CPU. If column types differ between parser batches, the
file is re-read with consistent types to preserve textual identifiers such as
IDs with leading zeros. Prefer Polars for supported high-volume workloads;
its native CPU pool is configured separately with `POLARS_MAX_THREADS` before
importing Polars or this package. Concurrent extractions sharing a cache are not
yet supported.

## Processing backends

### Polars and file-only extraction in 1.5.0

Since 1.6.0 the package requires Python 3.11+ and Polars >=2.1,<3; Python
3.10 and its Polars 2.0 line stay on 1.5.0. Existing `process_all()` and `polars_all()` return types are
unchanged. GPU acceleration is not included.

Use `process_all()` as the default high-level API. It auto-selects the backend
and always returns a pandas `DataFrame` together with `file_names`.

Use `pandas_all()` when you need pandas semantics explicitly, especially for
string queries and pandas-oriented callables.

Use `polars_all()` when you want the native Polars pipeline and native Polars
return type. The current Polars path supports:

- exact BvD ID filtering
- prefix or country-code BvD filtering
- multi-column BvD membership checks
- layered `AND_bvd_list` / `OR_bvd_list` filtering
- year-based `time_period` filtering
- `pl.Expr` filters

Both DataFrame-returning methods collect the complete result in RAM;
`process_all()` additionally converts Polars results to pandas. For large
file-only extractions, the new `export_all()` streams Parquet to Parquet:

```python
report = SFTP.export_all(destination="results/firms.parquet", dry_run=True)
if report.ok:
    output_files = SFTP.export_all(destination="results/firms.parquet", num_workers=8)
```

It reuses the configured column/BvD/AND/OR/date filters and accepts `pl.Expr`
queries, but rejects strings/callables and non-Parquet inputs. It returns one
completed output path in a list, leaves `SFTP.dfs` unchanged, and retains all
inputs. Unlike the older methods' output prefixes, its explicit `destination`
is a final `.parquet` filename. When omitted, generated naming uses
`output_root`; downloads still use `download_root`.

The file-only method ignores the materialized writer settings `output_format`,
`file_size_mb`, `concat_files` and `delete_files` by design. Existing outputs
are never overwritten. It checks every source schema, stages a temporary
sibling file and publishes only a closed, readable output. Atomic publication
requires filesystem hard-link support; unsupported filesystems fail rather
than falling back to partial copies or overwriting. Source files survive errors.

Streaming reduces intermediate/result memory pressure; it does not guarantee
a fixed memory ceiling or remove download/spill disk requirements. `num_workers`
still controls downloads, not the Polars native CPU pool. Set
`POLARS_MAX_THREADS` before importing Polars or `moodys_datahub`.

`process_all()`, `pandas_all()` and `polars_all()` also keep their full result
in `SFTP.dfs`. Selecting another table clears `SFTP.dfs`; repeated calls with
explicit `files=` do not, and nothing clears the variables you hold. Before
starting another large extraction, release both, so the old result is not kept
alive while the new one is built:

```python
df, _ = SFTP.process_all()
df.to_parquet("results/table_a.parquet")
del df
SFTP.dfs = None
```

The package does not clear results for you, and return types are unchanged.
For results that do not need to be in RAM, prefer `export_all()`, which writes
the file directly and leaves `SFTP.dfs` untouched.

After any `process_all()` call, inspect `SFTP.last_process_engine` and
`SFTP.last_process_reason` to see which backend was used and why.

`process_all()` routes to pandas when you use:
- string queries
- pandas-only callables
- `concat_files=False`
- custom `pool_method` or `n_batches`
- unsupported or mixed file formats

### Backend inspection example

```python
df, files = SFTP.process_all()

print(SFTP.last_process_engine)  # "polars" or "pandas"
print(SFTP.last_process_reason)  # e.g. "compatible" or "string_query"
```

## API highlights

The stable public API is centered on `moodys_datahub.Sftp`:

- session setup: `Sftp(...)`, `download_root`, `output_root`, `interactive`,
  `offline`, `tables_available()`, `set_data_product`, `set_table`,
  `select_data()`
- filtering: `select_cols`, `select_columns()`, `bvd_list`, `AND_bvd_list`,
  `OR_bvd_list`, `time_period`
- processing: `process_one()`, `process_all(dry_run=True)`, `pandas_all()`,
  `polars_all()`, `download_all(dry_run=True)`, `resolve_cache_file()`,
  `profile_table()`, `profile_tables()`
- diagnostics: `download_finished`, `last_process_engine`,
  `last_process_reason`
- helper workflows: `search_company_names()`, `search_bvd_changes()`,
  `batch_bvd_search()`, `orbis_to_moodys()`
- server maintenance: `delete_top_level_directories()` (dry run by default)

`search_company_names()` uses the Firmographics `bvd_id_and_name` table and an
indexed RapidFuzz matcher. It checks exact matches first, narrows fuzzy
candidates with prefix/token/length blocking, and supports scorer selection,
for example `scorer="token_sort_ratio"` or `scorer="token_set_ratio"`. If a
matching name belongs to several firms, the result includes a row for each
distinct BvD ID with that name and best score.

To narrow candidates by country, pass one country for all names or a list
aligned with the names. Country codes and names from the packaged metadata are
accepted:

```python
dk_matches = SFTP.search_company_names(names=["Acme"], country="DK")
mixed_matches = SFTP.search_company_names(
    names=["Acme", "Beta"], countries_by_name=["DK", "Sweden"]
)
```

The filter excludes IDs beginning with another recognised country code and
retains IDs with unrecognised or missing prefixes. Filtered results include
`Input_index`, `Input_name`, `Requested_country`, and `BvD_prefix_status`;
`unrecognized_prefix` does not verify the firm's country. An ID that happens
to begin with a different recognised code can still be excluded, even if that
prefix does not represent its country.

Use `Sftp(offline=True)` when you only need packaged metadata and do not want
to log in to the SFTP server. Offline mode supports helpers such as
`search_dictionary()`, `table_dates()`, `search_country_codes()`,
`company_suffix()`, and `offline_capabilities()`.

```python
from moodys_datahub import Sftp

SFTP = Sftp(offline=True, interactive=False)
SFTP.search_dictionary(search_word="revenue")
SFTP.offline_capabilities()
```

By default, `bvd_list` validates values against known country prefixes and a
BvD-like ID pattern. In non-interactive scripts, invalid-looking values raise a
`ValueError`. Set `allow_invalid_bvd_ids=True` to keep them and treat them as
exact IDs:

```python
SFTP = Sftp(interactive=False, allow_invalid_bvd_ids=True)
SFTP.bvd_list = [["custom-id-that-fails-the-format-check"], "bvd_id_number"]
```

`profile_table()` and `profile_tables()` default to `file_scope="first_file"`
and return a privacy-safe first-file column profile. The report includes dtypes,
missingness, uniqueness, date-format detection, BvD-ID-like value counts, and
operation-readiness hints without exposing source values, examples, top values,
or non-date min/max values.

Use `file_scope="all_files"` when you need a bounded complete scan. It stages
one CSV, Parquet, or Avro file at a time, removes newly downloaded files after
each scan, and returns a sampled column profile plus aggregate metadata in
`profile.attrs["table_summary"]` or `profile.attrs["table_summaries"]`. The
summary records source-file count, total rows, exact canonical BvD-ID count
when `bvd_id_number` or an explicit canonical column is present, date spans,
and BvD-ID-format counts. It never returns identifier values; date min/max are
aggregate metadata.

The BvD-ID heuristic is conservative: it only flags values that look like a
country-code prefix followed by digits, which avoids common name/address false
positives.

```python
profile = SFTP.profile_tables(
    selections={
        "Firmographics (Monthly)": ["bvd_id_and_name"],
        "Ownership": ["linkswitharchive", "beneficial_owners_10_10"],
    },
    save_report=True,
)

print(profile.attrs.get("report_path"))
```

```python
complete_profile = SFTP.profile_table(
    data_product="Firmographics (Monthly)",
    table="bvd_id_and_name",
    file_scope="all_files",
)
print(complete_profile.attrs["table_summary"]["row_count"])
```

`batch_bvd_search()` uses the workbook-driven `products.xlsx` /
`bvd_numbers.txt` workflow. Optional `AND_bvd_list` and `OR_bvd_list` arguments
apply the same layered BvD filtering model used by `process_all()`.

## Data Files

The package and repository include metadata workbooks under
`src/moodys_datahub/data`:

- `data_dict.xlsx`: broad Moody's DataHub data dictionary. It may include
  products that are not licensed or available in the current SFTP export.
  `Type` preserves the provider's declared type/length; `Remarks` retains
  column notes and labeled product/table context from the supplied dictionary.
  Missing source metadata remains blank. These declarations do not replace
  profiling the actual source-file schema. Product-specific coverage notes are
  not inherited merely because another product shares the same column schema.
- `data_dict_available.xlsx`: repository workbook with an overview of the data
  products available to the current setup/license. It is intentionally excluded
  from the built wheel unless packaging rules are changed. It retains the same
  `Type` and `Remarks` metadata for matching entries.
- `data_products.xlsx`: packaged product metadata used by the helper loaders.
- `date_cols.xlsx`: known date columns used by date filtering helpers.
- `country_codes.xlsx`: country-code metadata used by country/prefix BvD
  lookup.
- `products.xlsx` and `bvd_numbers.txt`: templates used by
  `batch_bvd_search()`.

## Installation

### Install from a GitHub release wheel

If you want a pinned wheel from a specific GitHub release, install it directly
from the release assets:

```bash
pip install https://github.com/CBS-HPC/moody-s_datahub/releases/download/v1.6.0/moodys_datahub-1.6.0-py3-none-any.whl
```

### Install from a local wheel

Build the package locally and install the wheel from `dist/`:

```bash
python -m build
pip install dist/moodys_datahub-1.6.0-py3-none-any.whl
```

The package pins `paramiko==3.5.1` because the current `pysftp` dependency is
not compatible with newer Paramiko releases. If you install from source, keep
that pin intact unless the SFTP backend is migrated away from `pysftp`.

## Requirements

- Python 3.11+
- Access to a Moody's DataHub SFTP export
- For CBS users: a personal private key (`.pem`) issued for the CBS SFTP setup

## SFTP Access

CBS users should contact CBS staff to obtain a personal private key used to
authenticate against the CBS SFTP server.

CBS connections use the Parquet service only. The CBS CSV service is retired:
the package no longer falls back to its account or advertises its catalog
entries. Replace explicit legacy CSV-service credentials with the standard
`Sftp(privatekey=...)` setup. CSV file processing and CSV output remain supported,
as do explicitly configured third-party SFTP servers.

For non-CBS SFTP servers, you also need the server `hostname`, `username`, and
the corresponding authentication credentials.

When connecting to an SFTP server, the package detects export folders and tries
to match them to DataHub products automatically. If multiple products share the
same table name, manual selection is required.

### Deleting whole top-level directories

`delete_top_level_directories()` removes an entire product directory from the
SFTP server, including every export, table and marker file in it. It is a dry
run by default and returns one row per directory with its data product, tables,
file count and size:

```python
plan = SFTP.delete_top_level_directories(["OLD_EXPORT_DIRECTORY"])
plan = SFTP.delete_top_level_directories(
    ["OLD_EXPORT_DIRECTORY"], dry_run=False, confirm=True
)
```

Pass exact names from the `Top-level Directory` column of `tables_available()`
or exact `Data Product` names. Only folders directly under the SFTP login
directory qualify. Deleting requires both `dry_run=False` and `confirm=True`,
and every name must resolve first; otherwise nothing is deleted. Deletion cannot
be undone. Offline and `local_repo` sessions cannot use it.

## Format Recommendation

Parquet is the recommended export format. It offers the best performance for
large tables because it is compressed, columnar, and typically split into many
smaller file parts.

CSV is supported, but it is often the slowest option and can produce extremely
large single files.

## System Recommendation

Large DataHub tables benefit from high-memory machines. A practical rule of
thumb in this package is roughly 12 GB of memory per worker.

For CBS users, UCloud machines with many cores, high memory, and strong network
throughput are recommended for large exports.

## Getting Started

- [How to get started](https://cbs-hpc.github.io/moody-s_datahub/mkdocs/how_to_get_started/)
- [Git repository](https://github.com/CBS-HPC/moody-s_datahub)
- [API reference](https://cbs-hpc.github.io/moody-s_datahub/mkdocs/api_reference/)

