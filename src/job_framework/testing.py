"""Testing a job: frames from a few rows, an `Inputs` from frames, and `ContractTests`, which every job's tests
subclass:

    from job_framework.testing import ContractTests
    from jobs.positions import job

    class TestContract(ContractTests):
        job = job

Its checks need nothing but the job's folder: no database, no network, no credentials. Each is a `check_*` method,
which a test of the same name without the prefix runs, so a job turns one off by overriding its test."""

import functools
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager, nullcontext
from dataclasses import replace
from datetime import date
from pathlib import Path
from types import ModuleType
from typing import ClassVar

import pandas as pd
import pyarrow as pa
from fi_core.data import Row, columns, conform, empty
from fi_core.data import frame as as_frame
from fi_core.data.layers import FolderLayer, first_date
from fi_core.errors import ContractError
from fi_core.files import ParquetDestination
from fi_core.storage import Root
from fi_core.testing import audit_no_io, check_imports

from job_framework import contract, runs
from job_framework.contract import Job
from job_framework.inputs import AS_OF_DATE, Inputs, bound_params_of
from job_framework.outputs import FileSink
from job_framework.publish import Opener

__all__ = ["FORBIDDEN", "ContractTests", "frame", "inputs"]

FORBIDDEN = (
    *(f"job_framework.{name}" for name in ("api", "cli", "publish", "runs", "runtime", "snapshots", "testing")),
    *(f"fi_core.{name}" for name in ("data.loader", "data.layers", "drivers", "environments", "files", "logs", "storage", "testing")),
    "azure",
    "dotenv",
    "mssql_python",
    "oracledb",
    "openpyxl",
)
"""What a job's module may not reach through its imports: everything that reads, writes or opens a connection."""


def frame(row: type[Row], *rows: Mapping[str, object], defaults: Mapping[str, object] | None = None) -> pd.DataFrame:
    """`rows` as `row`'s frame, each over `defaults`, conformed as a load conforms it: a column left out is null, a
    naive datetime is in its column's zone, and a `Decimal`, `date` or `str` converts as it would from a database."""
    names = [column.name for column in columns(row)]
    filled = [{**(defaults or {}), **values} for values in rows]
    if unknown := sorted({name for values in filled for name in values} - set(names)):
        msg = f"{row.__qualname__} has no columns {unknown}; it has {names}"
        raise TypeError(msg)
    if not filled:
        return empty(row)
    data = pd.DataFrame([{name: values.get(name) for name in names} for values in filled], columns=names, dtype=object)
    return as_frame(conform(data, row, name=f"a {row.__qualname__} frame", naive="in_zone")[0])


def inputs[I: Inputs](cls: type[I], *, as_of: date | str | None = None, **frames: pd.DataFrame) -> I:
    """A job's `Inputs` from frames by dataset name; a dataset not given has no rows."""
    declared = cls.declared()
    if unknown := sorted(set(frames) - set(declared)):
        msg = f"{cls.__qualname__} reads no datasets named {unknown}; it reads {sorted(declared)}"
        raise TypeError(msg)
    day = date.fromisoformat(as_of) if isinstance(as_of, str) else as_of
    return cls({name: frames[name] if name in frames else empty(dataset.row) for name, dataset in declared.items()}, as_of_date=day)


def _audited[**P, T](fn: Callable[P, T]) -> Callable[P, T]:
    @functools.wraps(fn)
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
        with audit_no_io():
            return fn(*args, **kwargs)

    return wrapped


class ContractTests:
    """The contract tests of one job. `fixture` is relative to the job's folder."""

    job: ClassVar[ModuleType]
    fixture: ClassVar[str] = "tests/fixture"

    @classmethod
    def contract(cls) -> Job:
        return contract.read(cls.job)

    def check_meta(self) -> None:
        """The job exports `Meta`, `Inputs`, `Outputs` and `transform`."""
        self.contract()

    def check_params(self) -> None:
        """Its default params validate, strictly, where it takes any."""
        self.contract().default_params()

    def check_sql(self) -> None:
        """Each SQL file exists and binds only `as_of_date`, its dataset's needs and the params it binds, in SQL
        Server's and Oracle's styles; each file path names only those, and each `FileSink` path only the run's scope."""
        job = self.contract()
        problems: list[str] = []
        for name, dataset in job.inputs.declared().items():
            allowed = {AS_OF_DATE, *dataset.needs, *bound_params_of(dataset)}
            for provider in dataset.all_providers().values():
                if isinstance(provider.query, Path) and not provider.query.exists():
                    problems.append(f"{name}: {provider.query} is missing")
                elif unknown := sorted(runs.query_binds(provider.query) - allowed):
                    problems.append(f"{name}: binds {unknown}, which neither the run's scope, its needs nor its bind_params give")
        for name, output in job.outputs.declared().items():
            if isinstance(output, FileSink) and (unknown := sorted(runs.template_fields(output.path) - {AS_OF_DATE, "run_id", "job"})):
                problems.append(f"{name}: its path names {unknown}, which a run's scope does not give")
        if problems:
            raise ContractError("\n".join(problems))

    def check_fixture(self, tmp_path: Path) -> None:
        """The transform runs on the fixture, which answers every input, and every check passes."""
        job = self.contract()
        result = self._run(job, tmp_path / "snapshots")
        if not result.ok:
            msg = f"{job.name} on its fixture: {result.record.status}\n" + "\n".join([*result.record.reasons, result.record.error or ""]).strip()
            raise ContractError(msg)

    def check_idempotency(self, tmp_path: Path) -> None:
        """Publishing the fixture's run twice, to Parquet tables and files in `tmp_path`, leaves them as publishing it
        once: a rerun repeats nothing. A job with an `Append()` output is checked only to publish twice."""
        job = self.contract()
        opener = _local_destinations(job, tmp_path / "destinations")
        states = []
        for attempt in ("first", "second"):
            result = self._run(job, tmp_path / "snapshots", publish=True, open_destination=opener)
            if result.record.status != "published":
                msg = f"{job.name}: the {attempt} publish was {result.record.status}: {result.record.error or result.record.reasons}"
                raise ContractError(msg)
            states.append(_state(tmp_path / "destinations"))
        if not all(output.rerun_safe for output in job.outputs.declared().values()):
            return  # an Append() inserts its rows again, as it says
        if changed := sorted(name for name in states[0].keys() | states[1].keys() if states[0].get(name) != states[1].get(name)):
            msg = f"{job.name}: publishing twice changed {changed}: write it with ReplaceWhere, Upsert or Replace"
            raise ContractError(msg)

    def check_imports(self) -> None:
        """The job's module cannot reach a database, a file or the network through its imports."""
        check_imports(self.job.__name__, FORBIDDEN)

    def test_meta(self) -> None:
        self.check_meta()

    def test_params(self) -> None:
        self.check_params()

    def test_sql(self) -> None:
        self.check_sql()

    def test_fixture(self, tmp_path: Path) -> None:
        self.check_fixture(tmp_path)

    def test_idempotency(self, tmp_path: Path) -> None:
        self.check_idempotency(tmp_path)

    def test_imports(self) -> None:
        self.check_imports()

    def _run(self, job: Job, snapshots: Path, *, publish: bool = False, open_destination: Opener | None = None) -> runs.Result:
        folder = job.directory / self.fixture
        guarded = replace(job, transform=_audited(job.transform), check=_audited(job.check) if job.check is not None else None)
        request = runs.Request(as_of_date=first_date([FolderLayer(Root.at(folder))]), layers=(folder,), publish=publish)
        return runs.run(guarded, request, runs.Runtime(None, Root.at(snapshots), open_loader=runs.layers_only, open_destination=open_destination))


def _local_destinations(job: Job, folder: Path) -> Opener:
    kinds = {output.destination: output.kind for output in job.outputs.declared().values()}

    def opened(name: str) -> AbstractContextManager[object]:
        return nullcontext(ParquetDestination(Root.at(folder / "tables" / name)) if kinds.get(name) == "table" else Root.at(folder / "files" / name))

    return opened


def _state(folder: Path) -> dict[str, pa.Table]:
    """Every table and file under `folder`, rows sorted."""
    found: dict[str, pa.Table] = {}
    for path in sorted(folder.rglob("*")):
        if not path.is_file() or path.name.startswith("."):
            continue
        if path.suffix.lower() == ".parquet":
            table = Root.at(path).read_arrow_table()
            table = table.cast(pa.schema([field.with_type(field.type.value_type) if pa.types.is_dictionary(field.type) else field for field in table.schema]))  # sort_by takes no dictionary
            found[path.relative_to(folder).as_posix()] = table.sort_by([(name, "ascending") for name in table.column_names]) if table.num_rows else table
        else:
            found[path.relative_to(folder).as_posix()] = pa.table({"bytes": [path.read_bytes()]})
    return found
