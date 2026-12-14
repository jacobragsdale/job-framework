# job-framework

The run loop batch jobs share. A job declares what it reads and writes, and transforms one into the other in a pure
pandas function; the framework loads, checks, snapshots and publishes the same way for every job:

- **Checks before any write.** Destination tables are checked against their rows before anything loads, outputs are
  conformed and checked after the transform, and nothing is written unless every check passed.
- **Steps in the order declared, consecutive tables of a destination in one transaction**, so a rerun of a day
  replaces it. Four write modes: `ReplaceWhere` (a day, or the values a frame holds), `Upsert`, `Replace` and
  `Append`. Tables, and Parquet or CSV files through `FileSink`.
- **Snapshots that replay.** A run saves its record, and its inputs as loaded and its writes with
  `snapshot_mode="full"` (by default only when it fails); `job replay` runs today's code on them and diffs the writes,
  and `job regress` does it for a job's recent published runs. `jf.load` and `jf.open_run` bring a job's inputs and
  runs into a notebook.
- **A laptop is enough.** `job run JOB --fixture --publish` runs on the job's fixture and writes Parquet tables in dev,
  with no database and no Docker.

A run is for one day, `--as-of DATE`; a job that reads a range takes it as params (`start_date`, `end_date`) bound
into its queries with `bind_params`.

It is built on `fi-core` (rows, datasets, the loader, drivers, files, storage, logs, environments, diffs, exit
codes), and adds the batch shape: write modes and their checks, snapshots, and the `job` command.

## A job

```python
from datetime import date
from decimal import Decimal
from typing import Annotated

import job_framework as jf

Meta = jf.Meta(owner=jf.Owner(team="Contoso Data", primary="data-oncall", email="data@contoso.com"), description="Each security's daily close.")


class Price(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    price_date: date
    close: Annotated[Decimal, jf.Precision(18, 6)]


class Inputs(jf.Inputs):
    prices = jf.Query(Price, source="source", sql="SELECT security_id, price_date, close FROM dbo.prices WHERE price_date = %(as_of_date)s", empty="not_ready")


class Outputs(jf.Outputs):
    daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))


def transform(inputs: Inputs) -> Outputs:
    return Outputs(daily_prices=inputs.prices.drop_duplicates(["security_id", "price_date"], keep="last"))
```

## Commands

```sh
uv run job run prices --fixture              # load from the fixture, transform, check; writes nothing
uv run job run prices --fixture --publish    # and write dev's Parquet tables
uv run job run prices --as-of 2026-11-05 --publish
uv run job list                              # recent runs
uv run job show latest                       # a run's record
uv run job diff prev latest                  # two runs' writes
uv run job replay latest                     # today's code on a run's saved inputs
uv run job regress prices --last 10          # replay a job's recent published runs
```

`src/job_framework/example/` is a complete job with its fixture and tests. [docs/design.md](docs/design.md) records
the first design and [docs/platform-and-airflow3-design.md](docs/platform-and-airflow3-design.md) how jobs are
scheduled and deployed.

## Developing

```sh
uv sync
uv run ruff check . && uv run ruff format --check . && uv run ty check && uv run lint-imports && uv run pytest
```

`fi-core` is a path dependency on a sibling checkout (see `pyproject.toml`).
