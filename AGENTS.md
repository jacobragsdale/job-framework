# Agent guide

This repo is job-framework, the package batch job repos depend on. A job is a folder in a repo's `jobs/`, whose
`job.py` exports `Meta`, `Inputs`, `Outputs`, `transform`, and optionally `Params` and `check`. The framework loads
its inputs for one day, runs its transform, conforms and checks its outputs, saves a snapshot, and with `--publish`
writes each destination's consecutive tables in one transaction. Exit codes are `fi_core`'s.

job-framework is thin on purpose. Rows, datasets, the loader, drivers, files, storage, logs, environments, diffs and
exit codes are `fi_core`'s. Never copy what it already does: call it. [docs/design.md](docs/design.md) records the
first design; `src/job_framework/example/` is the job to copy.

## Where things are

All paths are under `src/job_framework/`. A run flows top to bottom.

| Path | Holds |
|---|---|
| `__init__.py` | Every name job code uses, re-exported; `jf.run`, `jf.replay`, `jf.load` and `jf.open_run` load `api.py` on first use |
| `params.py` | `Params` |
| `inputs.py` | `Query`, `File`: thin factories over `fi_core.data.Dataset`; `Inputs` names each by its attribute |
| `outputs.py` | `Table`, `FileSink`, the write modes (`ReplaceWhere`, `Upsert`, `Replace`, `Append`), `Outputs` |
| `contract.py` | Finding a job by entry point (`job_framework.jobs`) or module, and reading its exports |
| `changes.py` | From outputs to conformed writes, and the framework's checks on them |
| `runtime.py` | `.env`, `JOB_FRAMEWORK_*` settings, the environment section and the snapshot root |
| `runs.py` | `run`, `replay`, `regress` and `compare_writes`, which `cli.py`, `api.py` and `testing.py` share |
| `snapshots.py` | The snapshot's files and `RunRecord` |
| `publish.py` | Destination checks before a run loads; tables in one transaction per destination; `FileSink` |
| `cli.py`, `api.py` | The `job` command (`run`, `replay`, `regress`, `show`, `diff`, `list`); `jf.run`, `jf.replay`, `jf.load`, `jf.open_run` |
| `testing.py` | `frame`, `inputs`, `ContractTests` |
| `example/` | A complete job, its fixture and its tests |

## Rules to keep

- Job code does no I/O. `lint-imports` checks the pure modules and the example job; each job's
  `ContractTests.test_imports` checks it in job repos.
- No `Any` in a first-party interface. Tests use fakes and direct injection, never `unittest.mock.patch`.
- Nothing is written unless every check passed, and only from `job run --publish`.
- A write mode, a decimal's `Precision`, a naive datetime's `Zone` and an input's `empty` are always declared.
- A query binds the run's `as_of_date`, its needs and its `bind_params`; other params never change what is read.
- A field added to `RunRecord` gets a default, so older snapshots load.
- Public-repo hygiene: `contoso` placeholders only; `tests/test_hygiene.py` refuses the old name and home folders.

## Checks

```sh
uv run ruff check . && uv run ruff format --check . && uv run ty check && uv run lint-imports && uv run pytest
```

After changing the example, run it as a job repo would:

```sh
uv run job run job_framework.example.job --fixture
```
