"""From a transform's outputs to the writes a run would make, and every reason it may not make them. Pure: it reads
frames and declarations, and nothing else.

Each output's frame is conformed to its row as Arrow (a naive datetime, a value that would round, or a null the row
forbids stops the run), then becomes `Writes` by its write mode. Then the checks every output gets: no key repeats in
what the run writes, and every row an insert adds is one its delete covers, so a rerun cannot add it twice."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

import pandas as pd
import pyarrow as pa
from fi_core.data import Row, Within, columns, conform, empty, frame
from fi_core.data.table import uncovered_rows
from fi_core.errors import InvalidData

from job_framework.outputs import Append, Output, Outputs, Replace, ReplaceWhere, Upsert


@dataclass(frozen=True, eq=False)
class Removal:
    """A delete: the rows whose `column` is `day` (every row when there is no column), and that match a row of
    `matching` (every row when it is None)."""

    column: str | None = None
    day: date | None = None
    matching: pa.Table | None = None


@dataclass(frozen=True, eq=False)
class Writes:
    """One output's changes, every table in its row's Arrow schema, applied in this order."""

    delete: Removal | None = None
    upsert: pa.Table | None = None
    insert: pa.Table | None = None

    def tables(self) -> dict[str, pa.Table]:
        """Each operation's rows, by operation, and the delete's matching values as `delete_matching`."""
        found = {"upsert": self.upsert, "insert": self.insert, "delete_matching": self.delete.matching if self.delete is not None else None}
        return {operation: table for operation, table in found.items() if table is not None}

    def main(self) -> pa.Table | None:
        """The rows the output was given: what the job's `check` sees."""
        return self.insert if self.insert is not None else self.upsert


@dataclass(frozen=True)
class Planned:
    name: str
    output: Output
    writes: Writes | None
    """None when the frame could not become writes at all, as one that does not conform to its row."""
    reasons: list[str]


def plan(outputs: Outputs, as_of_date: date | None) -> dict[str, Planned]:
    """Every declared output's writes, by name, in the order declared."""
    return {name: _plan(name, output, outputs.values[name], as_of_date) for name, output in outputs.declared().items()}  # noqa: PD011 -- Outputs.values is a mapping


def _plan(name: str, output: Output, value: pd.DataFrame, as_of_date: date | None) -> Planned:
    try:
        rows = conform(value, output.row, name=f"{name}'s rows", naive="reject")[0]
        writes = build(output, rows, as_of_date)
    except (InvalidData, ValueError, TypeError, LookupError) as error:
        return Planned(name, output, None, [f"{name}: {error}"])
    return Planned(name, output, writes, [f"{name}: {reason}" for reason in check(output, writes)])


def build(output: Output, rows: pa.Table, as_of_date: date | None) -> Writes:
    """The changes an output's write mode makes of its conformed rows."""
    match output.write:
        case Append():
            return Writes(insert=rows)
        case Replace():
            return Writes(delete=Removal(), insert=rows)
        case Upsert():
            return Writes(upsert=rows)
        case ReplaceWhere(date=column, matching=matching):
            if column is not None and as_of_date is None:
                msg = f"ReplaceWhere(date={column!r}) replaces the run's day, and this run has none: give it --as-of DATE"
                raise ValueError(msg)
            matched = rows.select(list(matching)).group_by(list(matching), use_threads=False).aggregate([]) if matching else None
            return Writes(delete=Removal(column, as_of_date if column is not None else None, matched), insert=rows)


def check(output: Output, writes: Writes) -> list[str]:
    """Why the run may not make `writes` to `output`, beyond its row."""
    reasons: list[str] = []
    for operation, table in (("upsert", writes.upsert), ("insert", writes.insert)):
        if output.key and table is not None and table.num_rows:
            keys = frame(table.select(list(output.key)))
            if len(repeated := keys[keys.duplicated(keep=False)].reset_index(drop=True)):
                reasons.append(f"{len(repeated.drop_duplicates())} keys appear more than once in its {operation}, such as {_example(repeated)}")
    removal = writes.delete
    if removal is not None and writes.insert is not None and writes.insert.num_rows and (removal.column is not None or removal.matching is not None):
        uncovered = uncovered_rows(writes.insert, within=delete_range(output.row, removal), matching=removal.matching)
        if len(uncovered):
            reasons.append(f"{len(uncovered)} inserted rows are outside what the delete removes, so a rerun would insert them twice, such as {_example(frame(uncovered.slice(0, 1)))}")
    return reasons


def delete_range(row: type[Row], removal: Removal) -> Within | None:
    """The rows of the removal's day: a date column's that day, a datetime column's in that UTC day."""
    if removal.column is None or removal.day is None:
        return None
    kind = next(column.kind for column in columns(row) if column.name == removal.column)
    if kind == "date":
        return Within(removal.column, removal.day, removal.day + timedelta(days=1))
    start = datetime.combine(removal.day, time(), UTC)
    return Within(removal.column, start, start + timedelta(days=1))


def _example(data: pd.DataFrame) -> str:
    first = data.iloc[0]
    return ", ".join(f"{name}={None if pd.isna(first[name]) else first[name]!r}" for name in data.columns)


def conformed_outputs(outputs: type[Outputs], planned: Mapping[str, Planned]) -> Outputs | None:
    """The outputs as their writes conformed them, for the job's `check`; None when any output failed to conform."""
    values: dict[str, pd.DataFrame] = {}
    for name, entry in planned.items():
        if entry.writes is None:
            return None
        main = entry.writes.main()
        values[name] = frame(main) if main is not None else empty(entry.output.row)
    return outputs(**values)
