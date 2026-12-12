"""Publishing a run's writes, in this order: each table destination (SQL Server, Oracle, or a dev `parquet-table`) in
one transaction, in the order its outputs are declared, then each file and HTTP output in the order declared, so the
least reversible goes last. The first failure stops the rest; what committed stays committed, and `job resume`
publishes the rest from the run's snapshot, the same rows, not a fresh extract.

Each publish is saved as `partial` before it is sent and with its outcome after, so a process that dies leaves "began,
end unknown" on exactly the one in flight. A table destination that raised rolled back, so it is `failed`; a sink that
raised may have written some of its rows, so it is `partial`.

In a table destination, each table and the ledger are written through the one `fi_core.data.table.Writer`, and commit
together. Inside the transaction each table is described again and checked against its row and the rows about to be
written; an `Append()` refuses an interval the ledger says it already holds, unless the run says `again`; and a run the
ledger already holds is not written twice."""

import logging
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from fi_core.data import Destination, Row, Table, check_table, check_values
from fi_core.environments import NoopDestination
from fi_core.errors import ExitCode, InvalidData, RunError
from fi_core.files import ParquetDestination
from fi_core.logs import failure, timed

from job_framework import ledger
from job_framework.changes import Writes, delete_range
from job_framework.interval import Interval
from job_framework.outputs import Output, TableOutput
from job_framework.snapshots import PublishRecord

log = logging.getLogger(__name__)

type Opener = Callable[[str], AbstractContextManager[object]]
"""Opens a destination by name, as `fi_core.environments.open_destination` does."""


class PublishRefusedError(InvalidData):
    """A publish the destination or the ledger says would be wrong: a table that drifted, rows that no longer fit, or a
    second append of an interval. Exit 5: rerunning will not help."""


@dataclass(frozen=True)
class Publication:
    run_id: str
    job: str
    interval: Interval | None
    version: str
    clock: Callable[[], datetime]
    again: bool = False
    """Append an interval the ledger says is published already."""
    ledger_name: Callable[[str], str] = lambda _destination: ledger.LEDGER

    @property
    def partition(self) -> str:
        return self.interval.partition if self.interval is not None else self.run_id


def keys(outputs: Mapping[str, Output]) -> list[str]:
    """The publishes a run makes, in order: each table destination, then `file:NAME` and `http:NAME` for each sink."""
    tables = list(dict.fromkeys(output.publish_key for output in outputs.values() if isinstance(output, TableOutput)))
    sinks = [output.publish_key for output in outputs.values() if not isinstance(output, TableOutput)]
    return tables + sinks


def publish(  # noqa: PLR0913 -- what to publish, where, and how to save its progress
    publication: Publication,
    outputs: Mapping[str, Output],
    writes: Mapping[str, Writes],
    open_destination: Opener,
    *,
    save: Callable[[Mapping[str, PublishRecord]], None],
    existing: Mapping[str, PublishRecord] | None = None,
) -> dict[str, PublishRecord]:
    """Each publish's outcome, in order, from where `existing` (a resumed run's) left off; the first failure ends it.
    `save` is called with every outcome so far before each publish is sent and after it."""
    from job_framework import sinks  # noqa: PLC0415 -- httpx and the file writers load only for a run that publishes to them

    records: dict[str, PublishRecord] = dict(existing or {})
    for key in keys(outputs):
        if key in records and records[key].status in {"committed", "skipped"}:
            continue
        records[key] = PublishRecord(status="partial", at=publication.clock())
        save(records)
        kind, _, name = key.partition(":")
        if not name:
            chosen = {output_name: output for output_name, output in outputs.items() if isinstance(output, TableOutput) and output.destination == key}
            records[key] = _guarded(publication, key, lambda chosen=chosen, key=key: _publish_tables(publication, key, chosen, writes, open_destination), raised="failed")
        elif kind == "file":
            output = outputs[name]
            planned = writes.get(name, Writes())
            records[key] = _guarded(publication, key, lambda output=output, name=name, planned=planned: sinks.publish_file(publication, name, output, planned, open_destination))  # ty: ignore[invalid-argument-type] -- a file key names a FileSink
        else:
            output = outputs[name]
            planned = writes.get(name, Writes())
            records[key] = _guarded(publication, key, lambda output=output, name=name, planned=planned: sinks.publish_http(publication, name, output, planned, open_destination))  # ty: ignore[invalid-argument-type] -- an http key names an HttpSink
        save(records)
        if records[key].status not in {"committed", "skipped"}:
            break
    return records


def _guarded(publication: Publication, key: str, attempt: Callable[[], PublishRecord], *, raised: Literal["failed", "partial"] = "partial") -> PublishRecord:
    """The publish's outcome; for one that raised, `raised`: `failed` for a transaction that rolled back, `partial` for a
    sink, which may have written some of its rows. A refusal is `failed` either way: it is raised before any write."""
    try:
        return attempt()
    except Exception as error:  # noqa: BLE001 -- failure() logs it, with its traceback where it is a bug
        failure(log, f"could not publish {key}", error)
        code = ExitCode.of(error)
        status = "failed" if isinstance(error, PublishRefusedError) else raised
        return PublishRecord(status=status, at=publication.clock(), error=f"{type(error).__name__}: {error}", exit_code=code, failure_kind=code.outcome)


def _publish_tables(publication: Publication, destination: str, outputs: Mapping[str, TableOutput], writes: Mapping[str, Writes], open_destination: Opener) -> PublishRecord:
    with open_destination(destination) as opened, timed(log, "published", destination=destination, outputs=list(outputs)) as logged:
        if isinstance(opened, NoopDestination):
            log.info("skipped: the environment names it noop", extra={"destination": destination})
            return PublishRecord(status="skipped", at=publication.clock())
        if not hasattr(opened, "writing"):
            msg = f"destination {destination} is a {type(opened).__name__}, which holds no tables: a Table writes to mssql, oracle or parquet-table"
            raise RunError(msg)
        counts = _write(publication, destination, opened, outputs, writes)  # ty: ignore[invalid-argument-type] -- it has `writing`, so it is a Destination
        logged["counts"] = counts
    return PublishRecord(status="committed", at=publication.clock(), counts=counts)


def _write(publication: Publication, destination: str, opened: Destination, outputs: Mapping[str, TableOutput], writes: Mapping[str, Writes]) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {}
    entries: list[ledger.Entry] = []
    missing_ok = isinstance(opened, ParquetDestination)
    ledger_table = publication.ledger_name(destination)
    with opened.writing() as writer:
        book = writer.table(ledger_table, ledger.LedgerRow, ledger.KEY)
        check_ledger(book, destination, ledger_table, missing_ok=missing_ok)
        if ledger.published(book, publication.run_id):
            log.info("already published", extra={"destination": destination})
            return {}
        ready: list[tuple[str, TableOutput, Table, Writes]] = []
        for name, output in outputs.items():
            planned = writes.get(name, Writes())
            table = writer.table(output.table, output.row, output.key)
            check_destination(output, table, planned, missing_ok=missing_ok)
            if not planned.rerun_safe and not publication.again and (runs := ledger.overlapping(book, publication.job, name, publication.interval)):
                scope = f"an interval that overlaps {publication.interval}" if publication.interval is not None else "it"
                msg = f"{name} appends, and runs {', '.join(runs)} already published {scope}: pass --again to insert its rows a second time"
                raise PublishRefusedError(msg)
            ready.append((name, output, table, planned))
        for name, output, table, planned in ready:
            found = apply(table, output.row, planned)
            counts[name] = vars(found)
            entries.append(ledger.Entry(publication.run_id, publication.job, name, output.table, publication.interval, planned.rerun_safe, found, publication.clock(), publication.version))
        ledger.record(book, entries)
        writer.commit()
    return counts


def check_ledger(table: Table, destination: str, ledger_table: str, *, missing_ok: bool) -> None:
    """Refuse a destination whose ledger table is missing or has drifted from `LedgerRow`."""
    spec = table.describe()
    if spec is None:
        if missing_ok:
            return
        msg = f"ledger table {ledger_table} does not exist in {destination}: `job ddl --ledger {ledger_table} --dialect ...` prints a CREATE TABLE for it"
        raise PublishRefusedError(msg)
    if reasons := check_table(ledger.LedgerRow, spec):
        raise PublishRefusedError(f"ledger table {ledger_table} in {destination} cannot take LedgerRow:\n" + "\n".join(f"  - {reason}" for reason in dict.fromkeys(reasons)))


def check_destination(output: TableOutput, table: Table, writes: Writes | None, *, missing_ok: bool) -> None:
    """Refuse a table that is not there, or has drifted from its row, or cannot hold the rows about to be written."""
    spec = table.describe()
    if spec is None:
        if missing_ok:
            return
        msg = f"{output.table} does not exist in {output.destination}: `job ddl` prints a CREATE TABLE for it"
        raise PublishRefusedError(msg)
    reasons = check_table(output.row, spec)
    if writes is not None:
        reasons += [reason for data in writes.tables().values() for reason in check_values(output.row, spec, data)]
    if reasons:
        raise PublishRefusedError(f"{output.table} in {output.destination} cannot take {output.row.__name__}:\n" + "\n".join(f"  - {reason}" for reason in dict.fromkeys(reasons)))


def apply(table: Table, row: type[Row], writes: Writes) -> ledger.Counts:
    deleted = upserted = inserted_new = inserted = 0
    if (removal := writes.delete) is not None:
        deleted = table.delete(within=delete_range(row, removal), matching=removal.matching)
    if writes.upsert is not None and writes.upsert.num_rows:
        upserted = table.upsert(writes.upsert)
    if writes.insert_new is not None and writes.insert_new.num_rows:
        inserted_new = table.insert_new(writes.insert_new)
    if writes.insert is not None and writes.insert.num_rows:
        inserted = table.insert(writes.insert)
    return ledger.Counts(deleted, upserted, inserted_new, inserted)
