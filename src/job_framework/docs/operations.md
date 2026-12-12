# Reference for operators

How a job runs where it is deployed: the commands, the settings, the environments file, and what a run leaves
behind. Job authors' reference is `job docs reference`.

## Commands

Every command accepts global `--env-file PATH` (before or after the subcommand) to load a specific `.env` file instead
of the repo's `.env` (failing fast if missing; process environment variables always win).

| Command | What |
|---|---|
| `job run JOB [--fixture] [--as-of DATE \| --interval A..B] [--params FILE] [--param K=V] [--data DIR] [--patches DIR] [--from-run RUN] [--label K=V] [--publish] [--again] [--snapshot-mode full\|on_failure\|metadata_only]` | Load, transform, check and save a snapshot; with `--publish`, write the outputs when every check passed |
| `job replay RUN\|latest\|prev [--job JOB] [--params FILE] [--param K=V] [--data DIR] [--patches DIR] [--samples N] [--atol X] [--rtol X]` | Run a saved run's transform again on its saved inputs, with the code of the day; print how its writes differ. Exits 5 on a difference |
| `job resume RUN\|latest [--job JOB] [--force] [--again]` | Finish publishing a run that failed partway, from its snapshot. `--force` sends again a sink that began and is not safe to resend; `--again` allows re-appending an overlapping interval |
| `job runs [JOB] [--last N] [--status S] [--env E] [--json]` | Recent runs, newest first, each a `run`, a `replay` or a `what-if` (given a fixture, `--data`, `--from-run` or `--patches`) |
| `job show RUN\|latest\|prev [--job JOB] [--json]` | One run's record |
| `job diff A B [--job JOB] [--samples N] [--atol X] [--rtol X]` | How two runs' writes differ (including delete ranges and schema evolution). Exits 5 on a difference |
| `job regress JOB [--last N] [--samples N] [--atol X] [--rtol X]` | Replay the last published runs (not replays or what-ifs); exits 5 when any changed, 1 when any crashed; runs saved without frames are skipped |
| `job doctor JOB` | Whether the job can run here, in `dev` unless `FI_ENVIRONMENT` says otherwise: contract, params, SQL files, active sources, destination kinds, tables, ledger and snapshot root |
| `job describe JOB` | Print the job's contract, params JSON schema, inputs, outputs, derived assets and meta as JSON |
| `job manifest [JOB ...] [--environments FILE] [--environment ENV] [--image IMAGE] [--repo NAME] [--output FILE]` | The repo's `manifest.json` for a scheduler; export it in `prod` (`--environment prod` or `FI_ENVIRONMENT=prod`), whose variables, secrets and alerting vars it lists |
| `job ddl JOB --dialect mssql\|oracle`, `job ddl --ledger [TABLE] --dialect ...` | `CREATE TABLE` for a job's tables, or the ledger (refusing unbounded key columns) |
| `job new repo NAME JOB [--dir PATH] [--template lean\|full] [--no-install\|--no-sync]`, `job new job NAME [--template ...] [--no-install\|--no-sync]` | A job repo, or a job in this one |
| `job list` | The jobs the installed packages list |
| `job docs [PAGE]` | The docs, on stdout alone |

`--fixture` answers the inputs from the job's `tests/fixture`, runs in `dev` unless `FI_ENVIRONMENT` says otherwise,
and takes the fixture's `as_of_date` from its `fixture.json`. `--from-run` answers every input from a saved run, for
its interval unless `--as-of` or `--interval` says another. `--fixture`, `--data`, `--patches`, and `--from-run` are
all refused in `prod`. A run without `--as-of` or `--interval` has no interval: any query or template that names
`as_of_date`, `interval_start`, or `interval_end` fails before anything is read.

`latest` and `prev` name the newest original run and the one before it: a replay and a what-if are never either, so
`job replay latest` compares against what production ran. Name a fixture run by its id, from `job runs`.
Replay requires saved inputs for every current dataset. Supply a new dataset with `--data DIR`.
Use `job run` for fresh source reads.

## Exit codes

| Code | Outcome | A scheduler should |
|---|---|---|
| 0 | ok | carry on |
| 1 | error | page the owner |
| 2 | usage | fix the command |
| 3 | not_ready | reschedule |
| 4 | unavailable | retry |
| 5 | invalid_data | fail, and page the owner |
| 6 | partial_publish | fail, then `job resume RUN` |

Every run writes its phase as it goes (`started`, `loaded`, `publishing`, `done`) with `fi_core.status.Tracker`, to
`JOB_STATUS_PATH`, else `/dev/termination-log`. Once publishing has begun, it never reports that nothing was written.
Its `recover_cmd` is `job resume RUN` while that can finish the run's publish, from the moment publishing begins, so a
process killed mid-publish leaves it too; otherwise it is empty. SIGTERM stops a run with exit 1, as its status says.
`job replay` and `job regress` write no termination status.

**Resuming with changed code.** Resume checks each destination, target and write mode. It compares
`ReplaceWhere` interval and matching columns with the saved delete, and checks the key on saved
`Upsert` and `InsertNew` operations. If these changed, or a keyed operation lacks key metadata,
resume with the original version. Neither `--force` nor `--again` bypasses these checks.

**A stale `publish.lock`.** One process publishes a run at a time: `job run --publish` and `job resume` hold
`publish.lock` in the run's folder. A process killed without unwinding leaves it, and `job resume` then refuses,
naming the host and pid that held it. Check that the process is gone, check each destination the record shows
`partial`, then delete the file and resume.

## Settings

| Variable | What |
|---|---|
| `FI_ENVIRONMENT` | The environments file's section: `dev`, `qa`, `prod` |
| `FI_ENVIRONMENTS` | The environments file, a path or `package:file.toml`; else the repo's `environments.toml`, else a bundled default registered via `fi_core.environments` |
| `JOB_FRAMEWORK_SNAPSHOT_ROOT` | Where runs save snapshots: a path or an `abfs://` URL. Else the section's `snapshot_root`, else, for a run that does not publish, the repo's `snapshots/` |
| `JOB_FRAMEWORK_GIT_SHA` | The job repo's commit, which every run records |
| `JOB_FRAMEWORK_IMAGE` | The container image reference, which every run records |
| `JOB_FRAMEWORK_LOAD_DEADLINE_S` | Maximum wall-clock seconds for loading all inputs; past it, exit 4 (`unavailable`) |
| `JOB_FRAMEWORK_LOG_LEVEL`, `JOB_FRAMEWORK_LOG_FORMAT` | `INFO`; `json` or `text` (falls back to `FI_LOG_LEVEL` / `FI_LOG_FORMAT`; default: text on a terminal, JSON otherwise) |
| `JOB_FRAMEWORK_PACKAGE_INDEX` | For `job new repo`: the index job-framework is installed from (falls back to `UV_INDEX`) |
| `JOB_STATUS_PATH` | Where the termination status goes |

`job` reads `.env` (or `--env-file`) without overriding process environment variables: precedence is `os.environ` >
`--env-file`/`.env` > desktop Key Vault (when `[environments.<env>.keyvault]` is set and `ficore auth login` is
active) > defaults. Keep `.env` to non-secret selectors (`FI_ENVIRONMENT`, `FI_ENVIRONMENTS`); production images run
`ficore auth check-no-desktop` during build to verify `fi-core[desktop]` is absent.

## The environments file

```toml
[environments.prod]
snapshot_root = "abfs://runs@contosodata.dfs.core.windows.net/jobs"

[environments.prod.sources.source]
kind = "mssql"
connection_string = "${SOURCE_CONNECTION_STRING}"

[environments.prod.destinations.warehouse]
kind = "mssql"
connection_string = "${WAREHOUSE_CONNECTION_STRING}"

[environments.prod.destinations.warehouse.write]
connection_string = "${WAREHOUSE_WRITE_CONNECTION_STRING}"
ledger = "dbo.job_publishes"

[environments.prod.alerting]
slack_webhook_url = "${SLACK_WEBHOOK_URL}"
```

Destination kinds: `mssql` and `oracle` (tables, with a `write` login and the `ledger` table's name), `parquet-table`
(a folder of Parquet tables, `root = "warehouse"`, for dev; refused in `prod`), `file` (`root`, under which each
`FileSink` writes its path), `http` (`url`, `headers`, optional `scope`), and `noop` (skipped on purpose). Sources
are `fi_core`'s: `mssql`, `oracle`, `http`, and the built-in `file`. `${VAR}` reads the effective environment when
opened (including `alerting.slack_webhook_url`, sent through `fi_core.http.open_client` with OS trust store and
corporate proxy support); `job manifest` lists every variable a job needs, split into plain values and secrets.

## What a run leaves

```text
SNAPSHOT_ROOT/JOB/RUN_ID/
  run.json                          the record: request, inputs, outputs, reasons, publishes, exit code
  params.json                       the params as read
  inputs/NAME.parquet               each input as loaded (with fi.key schema metadata when keyed)
  shadow/NAME.parquet               where an input's shadow provider differed from it
  outputs/NAME/OPERATION.parquet    each output's rows: upsert, insert_new, insert, delete_matching
```

The snapshot is saved before anything is published. A run that was not ready keeps no Parquet frames;
`--snapshot-mode on_failure` keeps them for a failure alone, and `metadata_only` never, once a publish has committed
(including after `job resume`). `run.json` then says `"frames_saved": false`, and such a run neither replays, diffs
nor resumes.

Each SQL or Parquet destination holds a ledger table, `job_publishes` unless the destination's `write.ledger` names
another, one row per run and output, written in the same transaction as the output's rows. `job ddl --ledger TABLE
--dialect mssql` prints its `CREATE TABLE`. A `FileSink` that appends keeps its own ledger at
`_job_framework/ledger/JOB/OUTPUT.jsonl` and serializes concurrent appends to the same target file under
`_job_framework/locks/<sha256>.lock` via `fi_core.storage.held` (atomic `O_EXCL` on local disk, SMB and NFSv3+; on
Azure Data Lake `pyarrow.fs` lacks exclusive create, so the lock checks-then-writes and narrows rather than closes a
race — keep `max_active_runs=1` in the scheduler for ADLS append sinks). Alerts go to Slack only where the section's
`alerting.slack_webhook_url` is set.
