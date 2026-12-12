"""From a transform's outputs to the writes a run would make, and every reason it may not make them. Pure: it reads
frames and declarations, and nothing else.

Each output's value becomes `Writes` by its write mode, each frame conformed to the output's row as Arrow (a naive
datetime, a value that would round, or a null the row forbids stops the run). Then the checks every table gets: no
key repeats in what the run writes, every row an insert adds is one its delete covers (so a rerun cannot add it twice),
and a delete that matches on values has no nulls, which would match nothing."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow as pa
from fi_core.data import Column, Row, columns, conform, frame
from fi_core.data.row import convert_column
from fi_core.data.table import Within, uncovered_rows
from fi_core.errors import InvalidData, SchemaError

from job_framework.interval import Interval
from job_framework.outputs import Append, Changes, Delete, FileSink, HttpSink, InsertNew, Manual, Output, Outputs, Range, Replace, ReplaceWhere, TableOutput, Upsert

OPERATIONS = ("upsert", "insert_new", "insert")
_OFFSET = re.compile(r"[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[Zz]|[+-]\d{2}(?::?\d{2})?)$")


@dataclass(frozen=True, eq=False)
class Removal:
    """A delete, its matching values conformed: rows in `within`, and equal to a row of `matching`; neither, every row."""

    within: Range | None = None
    matching: pa.Table | None = None


@dataclass(frozen=True, eq=False)
class Writes:
    """One output's changes, every table in its row's Arrow schema, applied in this order."""

    delete: Removal | None = None
    upsert: pa.Table | None = None
    insert_new: pa.Table | None = None
    insert: pa.Table | None = None

    @property
    def rerun_safe(self) -> bool:
        """Whether applying them twice leaves a table as applying them once: an insert is, only after a delete that
        covers every row it inserts, which the checks require."""
        return self.insert is None or self.delete is not None

    def tables(self) -> dict[str, pa.Table]:
        """Each operation's rows, by operation, and the delete's matching values as `delete_matching`."""
        found = {"upsert": self.upsert, "insert_new": self.insert_new, "insert": self.insert}
        if self.delete is not None and self.delete.matching is not None:
            found["delete_matching"] = self.delete.matching
        return {operation: table for operation, table in found.items() if table is not None}

    def main(self) -> pa.Table | None:
        """The rows a frame-mode output was given: what its `check` sees."""
        return self.insert if self.insert is not None else self.upsert if self.upsert is not None else self.insert_new


@dataclass(frozen=True)
class Planned:
    name: str
    output: Output
    writes: Writes | None
    """None when the value could not become writes at all, as a frame that does not conform to its row."""
    reasons: list[str]


def plan(outputs: Outputs, interval: Interval | None) -> dict[str, Planned]:
    """Every declared output's writes, by name, in the order declared."""
    return {name: _plan(name, output, outputs.values[name], interval) for name, output in outputs.declared().items()}  # noqa: PD011 -- Outputs.values is a mapping


def _plan(name: str, output: Output, value: pd.DataFrame | Changes, interval: Interval | None) -> Planned:
    try:
        writes = _conformed(name, output.row, build(output, value, interval))
    except (InvalidData, ValueError, TypeError, LookupError) as error:
        return Planned(name, output, None, [f"{name}: {error}"])
    return Planned(name, output, writes, [f"{name}: {reason}" for reason in check(output, writes)])


def build(output: Output, value: pd.DataFrame | Changes, interval: Interval | None) -> Changes:  # noqa: PLR0911 -- one return per write mode
    """The changes an output's write mode makes of a frame; `Manual()` takes the transform's own."""
    if isinstance(output, FileSink | HttpSink) and isinstance(value, pd.DataFrame):
        return Changes(delete=Delete(), insert=value) if isinstance(output, FileSink) and isinstance(output.write, Replace) else Changes(insert=value)
    write = output.write if isinstance(output, TableOutput) else None
    match write, value:
        case Manual(), Changes():
            return value
        case Append(), pd.DataFrame():
            return Changes(insert=value)
        case Replace(), pd.DataFrame():
            return Changes(delete=Delete(), insert=value)
        case ReplaceWhere(interval=column, matching=matching), pd.DataFrame():
            within = None
            if column is not None:
                if interval is None:
                    msg = f"ReplaceWhere({column!r}) replaces the run's interval, and this run has none: give it --as-of or --interval"
                    raise ValueError(msg)
                within = Range(column, interval.start, interval.end)
            match_frame: pd.DataFrame | None = None
            if matching:
                if missing := [col for col in matching if col not in value.columns]:
                    msg = f"{output.target}: ReplaceWhere(matching=...) needs columns {missing}, which the returned frame does not have"
                    raise SchemaError(msg, reasons=(msg,))
                match_frame = value[list(matching)]
            return Changes(delete=Delete(within, match_frame), insert=value)
        case Upsert(), pd.DataFrame():
            return Changes(upsert=value)
        case InsertNew(), pd.DataFrame():
            return Changes(insert_new=value)
        case _:
            msg = f"{output.target} takes a {'Changes' if isinstance(write, Manual) else 'DataFrame'}, not a {type(value).__name__}"
            raise TypeError(msg)


def _conformed(name: str, row: type[Row], changes: Changes) -> Writes:
    """The changes with every frame conformed to the row, refusing a naive datetime. Each failing frame's problems
    are collected, so one `InvalidData` names them all."""
    problems: list[str] = []
    failures: list[pd.DataFrame] = []
    by_name = {column.name: column for column in columns(row)}

    def conformed(data: pd.DataFrame | None, operation: str) -> pa.Table | None:
        if data is None:
            return None
        try:
            return conform(data, row, name=f"{name}'s {operation}", naive="reject")[0]
        except InvalidData as error:
            problems.append(str(error))
            if error.failures is not None:
                failures.append(error.failures)
            return None

    removal = None
    if (delete := changes.delete) is not None:
        if delete.within is not None:
            if (column := by_name.get(delete.within.column)) is None:
                problems.append(f"{name}'s delete: {row.__name__} has no column {delete.within.column!r}")
            elif column.kind not in {"date", "datetime"}:
                problems.append(f"{name}'s delete: Range({delete.within.column!r}) needs a date or datetime column of {row.__name__}, not {column.kind}")
        matching = None
        if delete.matching is not None:
            try:
                matching = _distinct(_columns(row, delete.matching, name=f"{name}'s delete"))
            except (InvalidData, LookupError, TypeError, ValueError) as error:
                problems.append(str(error))
        removal = Removal(delete.within, matching)
    writes = Writes(removal, conformed(changes.upsert, "upsert"), conformed(changes.insert_new, "insert_new"), conformed(changes.insert, "insert"))
    if problems:
        raise InvalidData("; ".join(problems), failures=pd.concat(failures, ignore_index=True) if failures else None)
    return writes


def _columns(row: type[Row], data: pd.DataFrame, *, name: str) -> pa.Table:
    """Some of a row's columns, each converted as `conform(..., naive='reject')` converts it."""
    by_name = {column.name: column for column in columns(row)}
    names = [str(column) for column in data.columns]
    if unknown := [col for col in names if col not in by_name]:
        msg = f"{name}: {row.__name__} has no columns {unknown}; its columns are {list(by_name)}"
        raise SchemaError(msg, reasons=(msg,))
    table = pa.Table.from_pandas(data, preserve_index=False)
    converted: dict[str, pa.Array] = {}
    for col_name in table.column_names:
        values = table.column(col_name)
        column = by_name[col_name]
        if column.kind == "datetime":
            _reject_naive(values, column, name=name)
        converted[col_name] = convert_column(row, col_name, values, name=name)
    return pa.table(converted)


def _reject_naive(values: pa.ChunkedArray, column: Column, *, name: str) -> None:
    kind = values.type
    if pa.types.is_timestamp(kind) and kind.tz is None:
        msg = f"{name}.{column.name}: naive datetimes where aware ones are expected: give them a timezone"
        raise SchemaError(msg, reasons=(msg,))
    if pa.types.is_string(kind) or pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
        bad = [item for item in values.to_pylist() if isinstance(item, str) and not _OFFSET.search(item)]
        if bad:
            msg = f"{name}.{column.name}: {bad[0]!r} has no timezone offset: give it a timezone"
            raise InvalidData(msg, reasons=(msg,))


def _distinct(table: pa.Table) -> pa.Table:
    return table.group_by(table.column_names, use_threads=False).aggregate([]) if table.num_columns else table


def check(output: Output, writes: Writes) -> list[str]:  # noqa: C901, PLR0912 -- every output-level invariant checked in order
    """Why the run may not make `writes` to `output`, beyond its row."""
    reasons: list[str] = []
    if not output.key and (writes.upsert is not None or writes.insert_new is not None):
        ops = [op for op, table in (("upsert", writes.upsert), ("insert_new", writes.insert_new)) if table is not None]
        reasons.append(f"{', '.join(ops)} matches rows by key, and {output.target} declares no key: give key=('id', ...)")
    if output.key:
        key_cols = list(output.key)
        key_tables = [table.select(key_cols) for op, table in writes.tables().items() if op in OPERATIONS and table.num_rows > 0]
        if key_tables:
            keys = pd.concat([frame(table) for table in key_tables], ignore_index=True)
            repeated = keys[keys.duplicated(keep=False)].reset_index(drop=True)
            if len(repeated):
                reasons.append(f"{len(repeated.drop_duplicates())} keys appear more than once in what the run writes, such as {_example(repeated)}")
    if (delete := writes.delete) is not None:
        by_name = {column.name: column for column in columns(output.row)}
        valid_within = True
        if (within := delete.within) is not None:
            column = by_name.get(within.column)
            if column is None:
                reasons.append(f"the delete's range names {within.column!r}, which {output.row.__name__} does not have")
                valid_within = False
            elif column.kind not in {"date", "datetime"}:
                reasons.append(f"the delete's range column {within.column!r} is {column.kind}, not date or datetime")
                valid_within = False
            elif within.start >= within.end:
                reasons.append(f"the delete's range starts at {within.start}, not before its end {within.end}")
            elif column.kind == "datetime" and column.zone is not None:
                zone = ZoneInfo(column.zone)
                wall_start = within.start.astimezone(zone).replace(tzinfo=None)
                wall_end = within.end.astimezone(zone).replace(tzinfo=None)
                if wall_start >= wall_end:
                    reasons.append(f"the delete's range {within.start}..{within.end} crosses a DST fall-back in {column.zone} where local wall time {wall_start} is not before {wall_end}")
        if delete.matching is not None:
            if not delete.matching.num_columns:
                reasons.append("the delete matches on no columns: Delete() with neither within nor matching deletes every row")
            elif nulls := sum(delete.matching.column(column).null_count for column in delete.matching.column_names):
                reasons.append(f"the delete matches on {nulls} nulls, which match nothing")
        if valid_within and writes.insert is not None and writes.insert.num_rows > 0 and (delete.within is not None or delete.matching is not None):
            uncovered = uncovered_rows(writes.insert, within=delete_range(output.row, delete), matching=delete.matching)
            if len(uncovered):
                reasons.append(f"{len(uncovered)} inserted rows are outside what the delete removes, so a rerun would insert them twice, such as {_example(frame(uncovered.slice(0, 1)))}")
    return reasons


def delete_range(row: type[Row], removal: Removal) -> Within | None:
    """Use identical date rounding for replacement checks and the actual delete."""
    within = removal.within
    if within is None:
        return None
    kind = next(column.kind for column in columns(row) if column.name == within.column)
    start, end = date_bounds(within) if kind == "date" else (within.start, within.end)
    return Within(within.column, start, end)


def date_bounds(within: Range) -> tuple[date, date]:
    """A range over a date column as dates: a date is in it when its midnight UTC is, so each end rounds up to a
    whole day."""

    def ceiling(moment: datetime) -> date:
        return moment.date() if moment.time() == time() else moment.date() + timedelta(days=1)

    return ceiling(within.start), ceiling(within.end)


def _example(data: pd.DataFrame) -> str:
    first = data.iloc[0]
    return ", ".join(f"{name}={_plain(first[name])!r}" for name in data.columns)


def _plain(value: object) -> object:
    if value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def conformed_outputs(outputs: type[Outputs], planned: Mapping[str, Planned]) -> Outputs | None:
    """The outputs as their writes conformed them, for the job's `check`; None when any output failed to conform."""
    values: dict[str, pd.DataFrame | Changes] = {}
    for name, entry in planned.items():
        if entry.writes is None:
            return None
        writes = entry.writes
        if entry.output.is_manual:
            delete = None
            if writes.delete is not None:
                delete = Delete(writes.delete.within, frame(writes.delete.matching) if writes.delete.matching is not None else None)
            values[name] = Changes(delete, *(frame(table) if table is not None else None for table in (writes.upsert, writes.insert_new, writes.insert)))
        else:
            main = writes.main()
            values[name] = frame(main) if main is not None else pd.DataFrame()
    return outputs(**values)
