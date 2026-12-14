"""What the tests share: a small job built in code, a fake SQL source that records what it is asked, and a runtime that
loads through it and publishes to Parquet tables and files under `tmp_path`."""

from collections.abc import Generator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from typing import Annotated

import pyarrow as pa
from fi_core.data import Bind
from fi_core.data.loader import Loader
from fi_core.environments import NoopDestination
from fi_core.files import FileSource, ParquetDestination
from fi_core.storage import Root

import job_framework as jf
from job_framework import contract, runs
from job_framework.contract import Job

DAY = date(2026, 11, 5)
CLOCK = datetime(2026, 11, 6, 7, 0, tzinfo=UTC)
META = jf.Meta(owner=jf.Owner(team="Contoso Data", primary="data-oncall", email="data@contoso.com"), description="Daily prices.")


class Price(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    price_date: date
    close: Annotated[Decimal, jf.Precision(18, 6)]


PRICES_SQL = "SELECT security_id, price_date, close FROM dbo.prices WHERE price_date = %(as_of_date)s"


def prices(*rows: tuple[str, date, str]) -> pa.Table:
    return pa.table(
        {"security_id": [row[0] for row in rows], "price_date": pa.array([row[1] for row in rows], pa.date32()), "close": pa.array([Decimal(row[2]) for row in rows], pa.decimal128(18, 6))}
    )


@dataclass
class FakeSql:
    """A SQL source: each query's answer, and every call in order, with its binds."""

    answers: Mapping[str, pa.Table]
    calls: list[dict[str, Bind]] = field(default_factory=list)

    def fetch(self, query: object, binds: Mapping[str, Bind], /) -> pa.Table:
        self.calls.append(dict(binds))
        return self.answers[str(query)]

    @contextmanager
    def read_only(self) -> Generator[FakeSql]:
        yield self


def module(folder: Path, **exports: object) -> ModuleType:
    """A job module, as though `folder / "job.py"` defined `exports`."""
    made = ModuleType("contoso_job")
    made.__file__ = str(folder / "job.py")
    for key, value in exports.items():
        setattr(made, key, value)
    return made


class PriceInputs(jf.Inputs):
    prices = jf.Query(Price, source="db", sql=PRICES_SQL, empty="allow")


class PriceOutputs(jf.Outputs):
    daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))


def copy(inputs: PriceInputs) -> PriceOutputs:
    return PriceOutputs(daily_prices=inputs.prices)


def price_job(folder: Path, **exports: object) -> Job:
    """A job that reads the day's prices from `db` and writes them to `warehouse.daily_prices`, unless `exports`
    replace its parts. Given `Outputs` alone, its transform writes the prices to each of them."""
    found: dict[str, object] = {"Meta": META, "Inputs": PriceInputs, "Outputs": PriceOutputs, "transform": copy}
    if (outputs := exports.get("Outputs")) is not None and "transform" not in exports and isinstance(outputs, type) and issubclass(outputs, jf.Outputs):
        found["transform"] = lambda inputs: outputs(**dict.fromkeys(outputs.declared(), inputs.prices))
    return contract.read(module(folder, **(found | exports)))


@dataclass
class Harness:
    """A runtime over a fake SQL source named `db`, publishing tables to `tmp/NAME` and files to `tmp/files*`."""

    folder: Path
    sql: FakeSql
    broken: set[str] = field(default_factory=set)
    """Destinations that fail when opened."""

    @property
    def snapshots(self) -> Root:
        return Root.at(self.folder / "snapshots")

    def loader(self) -> AbstractContextManager[Loader]:
        return nullcontext(Loader({"db": self.sql, "file": FileSource()}))

    def destination(self, name: str) -> AbstractContextManager[object]:
        if name in self.broken:
            msg = f"{name} is down"
            raise ConnectionError(msg)
        if name.startswith("files"):
            return nullcontext(Root.at(self.folder / name))
        if name == "noop":
            return nullcontext(NoopDestination(name))
        return nullcontext(ParquetDestination(Root.at(self.folder / name)))

    def runtime(self) -> runs.Runtime:
        return runs.Runtime(None, self.snapshots, clock=lambda: CLOCK, open_loader=self.loader, open_destination=self.destination)

    def run(self, job: Job, **request: object) -> runs.Result:
        """A run of `job` for `DAY`, saving its frames (`snapshot_mode="full"`) unless the test says otherwise."""
        options: dict[str, object] = {"as_of_date": DAY, "snapshot_mode": "full", **request}
        return runs.run(job, runs.Request(**options), self.runtime())  # ty: ignore[invalid-argument-type] -- a test's options

    def table(self, name: str, destination: str = "warehouse") -> pa.Table:
        return Root.at(self.folder / destination / f"{name}.parquet").read_arrow_table()


def harness(folder: Path, *rows: tuple[str, date, str]) -> Harness:
    return Harness(folder, FakeSql({PRICES_SQL: prices(*(rows or (("XS1", DAY, "101.5"), ("XS2", DAY, "99"))))}))
