"""Publishing a run's writes, in the order its outputs are declared, as steps: consecutive tables of one destination
(SQL Server, Oracle, or a dev `parquet-table`) are one step, in one transaction; a file is a step of its own. A
destination's tables declared again after a file are a later step of their own, `DEST#2`. The first failure stops the
rest; what committed stays committed, and a rerun of the day finishes it, since every write mode but `Append()`
leaves a destination as one run would.

Inside the transaction each table is described again and checked against its row and the rows about to be written,
so a table that drifted since the run began is refused before anything is written. A delete that matches on values,
given none, deletes nothing, whatever the driver would make of an empty match."""

import logging
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import date, datetime
from typing import cast

import pyarrow as pa
from fi_core.data import Destination, Row, Table, check_table, check_values, conform, empty_table
from fi_core.environments import NoopDestination
from fi_core.errors import ExitCode, InvalidData, RunError
from fi_core.files import ParquetDestination, read_file, write_file
from fi_core.logs import failure, timed
from fi_core.storage import Root

from job_framework.changes import Writes, delete_range
from job_framework.outputs import Append, FileSink, Output, OutputKind
from job_framework.outputs import Table as TableOutput
from job_framework.snapshots import PublishRecord

log = logging.getLogger(__name__)

type Opener = Callable[[str], AbstractContextManager[object]]
"""Opens a destination by name, as `fi_core.environments.open_destination` does."""


class PublishRefusedError(InvalidData):
    """A publish the destination says would be wrong: a table that drifted, or rows that no longer fit. Exit 5."""


@dataclass(frozen=True)
class Publication:
    run_id: str
    job: str
    as_of_date: date | None
    clock: Callable[[], datetime]


@dataclass(frozen=True)
class PublishStep:
    """One publish: a table destination's consecutive tables, in one transaction, or one file."""

    key: str
    """`DEST` for a destination's first tables step, `DEST#2` for its second; `file:NAME` for a file."""
    kind: OutputKind
    destination: str
    output_names: tuple[str, ...]


def steps(outputs: Mapping[str, Output]) -> list[PublishStep]:
    """The publishes a run makes, in the order its outputs are declared."""
    found: list[PublishStep] = []
    seen: dict[str, int] = {}
    for name, output in outputs.items():
        last = found[-1] if found else None
        if output.kind != "table":
            found.append(PublishStep(f"file:{name}", "file", output.destination, (name,)))
        elif last is not None and last.kind == "table" and last.destination == output.destination:
            found[-1] = PublishStep(last.key, "table", last.destination, (*last.output_names, name))
        else:
            seen[output.destination] = count = seen.get(output.destination, 0) + 1
            found.append(PublishStep(output.destination if count == 1 else f"{output.destination}#{count}", "table", output.destination, (name,)))
    return found


def publish(publication: Publication, outputs: Mapping[str, Output], writes: Mapping[str, Writes], open_destination: Opener) -> dict[str, PublishRecord]:
    """Each step's outcome, in order; the first failure ends it."""
    records: dict[str, PublishRecord] = {}
    for step in steps(outputs):
        try:
            if step.kind == "table":
                chosen = {name: output for name in step.output_names if isinstance(output := outputs[name], TableOutput)}
                records[step.key] = _publish_tables(publication, step.destination, chosen, writes, open_destination)
            else:
                name = step.output_names[0]
                records[step.key] = _publish_file(publication, name, outputs[name], writes[name], open_destination)
        except Exception as error:  # noqa: BLE001 -- failure() logs it, with its traceback where it is a bug
            failure(log, f"could not publish {step.key}", error)
            records[step.key] = PublishRecord(status="failed", at=publication.clock(), error=f"{type(error).__name__}: {error}", exit_code=ExitCode.of(error))
            break
    return records


def _publish_tables(publication: Publication, destination: str, outputs: Mapping[str, TableOutput], writes: Mapping[str, Writes], open_destination: Opener) -> PublishRecord:
    with open_destination(destination) as opened, timed(log, "published", destination=destination, outputs=list(outputs)) as logged:
        if isinstance(opened, NoopDestination):
            log.info("skipped: the environment names it noop", extra={"destination": destination})
            return PublishRecord(status="skipped", at=publication.clock())
        counts: dict[str, dict[str, int]] = {}
        with _tables_of(opened, destination).writing() as writer:
            ready = [(name, output, writer.table(output.table, output.row, output.key)) for name, output in outputs.items()]
            for name, output, table in ready:
                check_destination(output, table, writes[name], missing_ok=isinstance(opened, ParquetDestination))
            for name, output, table in ready:
                counts[name] = apply(table, output.row, writes[name])
            writer.commit()
        logged["counts"] = counts
    return PublishRecord(status="committed", at=publication.clock(), counts=counts)


def _tables_of(opened: object, destination: str) -> Destination:
    if not callable(getattr(opened, "writing", None)):
        msg = f"destination {destination} is a {type(opened).__name__}, which holds no tables: a Table writes to mssql, oracle or parquet-table"
        raise RunError(msg)
    return cast("Destination", opened)


def check_destination(output: TableOutput, table: Table, writes: Writes | None, *, missing_ok: bool) -> None:
    """Refuse a table that is not there, or has drifted from its row, or cannot hold the rows about to be written."""
    spec = table.describe()
    if spec is None:
        if missing_ok:
            return
        msg = f"{output.table} does not exist in {output.destination}: create it with a column for each of {output.row.__name__}'s fields"
        raise PublishRefusedError(msg)
    reasons = check_table(output.row, spec)
    if writes is not None:
        reasons += [reason for data in writes.tables().values() for reason in check_values(output.row, spec, data)]
    if reasons:
        raise PublishRefusedError(f"{output.table} in {output.destination} cannot take {output.row.__name__}:\n" + "\n".join(f"  - {reason}" for reason in dict.fromkeys(reasons)))


def apply(table: Table, row: type[Row], writes: Writes) -> dict[str, int]:
    counts = {"deleted": 0, "upserted": 0, "inserted": 0}
    # Matching no values deletes nothing: never left to a driver, which might read an empty match as no filter.
    if (removal := writes.delete) is not None and (removal.matching is None or removal.matching.num_rows > 0):
        counts["deleted"] = table.delete(within=delete_range(row, removal), matching=removal.matching)
    if writes.upsert is not None and writes.upsert.num_rows:
        counts["upserted"] = table.upsert(writes.upsert)
    if writes.insert is not None and writes.insert.num_rows:
        counts["inserted"] = table.insert(writes.insert)
    return counts


def formatted(path: str, publication: Publication) -> str:
    """`path` with the run's scope filled in, as `valuations/{as_of_date}.csv`."""
    scope: dict[str, object] = {"run_id": publication.run_id, "job": publication.job}
    if publication.as_of_date is not None:
        scope["as_of_date"] = publication.as_of_date
    try:
        return path.format(**scope)
    except KeyError as error:
        msg = f"{path} names {error}, which this run's scope does not give: {sorted(scope)}"
        raise RunError(msg) from None


def _publish_file(publication: Publication, name: str, sink: Output, writes: Writes, open_destination: Opener) -> PublishRecord:
    if not isinstance(sink, FileSink):
        msg = f"{name} is a {type(sink).__name__}, which publishes with its destination's other tables"
        raise TypeError(msg)
    rows = writes.insert if writes.insert is not None else empty_table(sink.row)
    with open_destination(sink.destination) as opened, timed(log, "published file", output=name) as logged:
        if isinstance(opened, NoopDestination):
            return PublishRecord(status="skipped", at=publication.clock())
        if not isinstance(opened, Root):
            msg = f'{name} writes a file, and destination {sink.destination} is a {type(opened).__name__}: give it kind = "file"'
            raise RunError(msg)
        target = opened / formatted(sink.path, publication)
        written = rows
        if isinstance(sink.write, Append) and target.exists():
            existing, _ = conform(read_file(target), sink.row, name=f"{target.location} as it is", naive="in_zone", extra="ignore")
            written = pa.concat_tables([existing, rows.replace_schema_metadata(existing.schema.metadata)])
        write_file(target, written)
        logged["rows"] = rows.num_rows
    return PublishRecord(status="committed", at=publication.clock(), counts={name: {"inserted": rows.num_rows}})


def destination_problems(outputs: Mapping[str, Output], open_destination: Opener) -> list[str]:
    """Every reason the destinations cannot take their rows, found before anything loads: a destination of the wrong
    kind, and each table against its row. A missing dev `parquet-table` is fine: the first publish makes it."""
    reasons: list[str] = []
    for step in steps(outputs):
        with open_destination(step.destination) as opened:
            if isinstance(opened, NoopDestination):
                continue
            if step.kind == "file":
                if not isinstance(opened, Root):
                    reasons.append(f'{step.output_names[0]}: destination {step.destination} is a {type(opened).__name__}, not a folder: give it kind = "file"')
                continue
            reasons += _table_problems(step, outputs, opened)
    return reasons


def _table_problems(step: PublishStep, outputs: Mapping[str, Output], opened: object) -> list[str]:
    try:
        tables = _tables_of(opened, step.destination)
    except RunError as error:
        return [str(error)]
    reasons: list[str] = []
    with tables.writing() as writer:
        for name in step.output_names:
            output = outputs[name]
            if isinstance(output, TableOutput):
                try:
                    check_destination(output, writer.table(output.table, output.row, output.key), None, missing_ok=isinstance(opened, ParquetDestination))
                except PublishRefusedError as error:
                    reasons.append(f"{name}: {error}")
    return reasons
