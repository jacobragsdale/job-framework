"""What a job writes. Each output is a class attribute of the job's `Outputs`: the destination the environment names,
what it writes there, and how, which every output says, since nothing about a write is assumed. Outputs publish in
the order declared; consecutive tables of one destination share one transaction.

| Output | Writes |
|---|---|
| `Table(row, destination=, table=, write=)` | a SQL table, or a `parquet-table` in dev |
| `FileSink(row, destination=, path=, write=)` | a `.parquet` or `.csv` file under a `file` destination's root |

A table's write mode says what a run deletes before it inserts, so that a rerun of a day leaves the table as one run:

| Mode | Writes |
|---|---|
| `ReplaceWhere(date=COLUMN)` | delete the rows of the run's `as_of_date`, then insert |
| `ReplaceWhere(matching=(COLUMN, ...))` | delete the rows matching the frame's values, then insert; with `date=` too, both |
| `Upsert()` | update or insert by the output's `key` |
| `Replace()` | delete every row, then insert |
| `Append()` | insert: a rerun inserts its rows again |

A `FileSink` is written with `Replace()`, which rewrites the file, or `Append()`, which adds the run's rows to it."""

import re
from dataclasses import dataclass
from typing import Literal, Self, overload

import pandas as pd
from fi_core.data import Row, columns

NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
"""An output's or a destination's name."""
TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]{0,127}(\.[A-Za-z_][A-Za-z0-9_$]{0,127})?$")
FILE_SUFFIXES = (".parquet", ".csv")
_WINDOWS_DRIVE = re.compile(r"^[A-Za-z]:")

type OutputKind = Literal["table", "file"]


@dataclass(frozen=True)
class Append:
    pass


@dataclass(frozen=True)
class Replace:
    pass


@dataclass(frozen=True)
class Upsert:
    pass


@dataclass(frozen=True)
class ReplaceWhere:
    """Delete the rows whose `date` column is the run's `as_of_date`, and whose `matching` columns equal a row of the
    frame, then insert the frame. Every row it inserts must be one the delete covers, or a rerun would insert it
    twice. A frame of no rows, matching on values, deletes nothing."""

    date: str | None = None
    matching: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.date is None and not self.matching:
            msg = "ReplaceWhere names the rows it replaces: date=COLUMN, matching=(COLUMN, ...), or both"
            raise ValueError(msg)


type Write = ReplaceWhere | Upsert | Replace | Append
type FileWrite = Replace | Append


class Output:
    """A declared output of rows of one `Row`, named by its attribute on the job's `Outputs`. On an `Outputs`
    instance it is the frame the transform returned."""

    kind: OutputKind

    def __init__(self, row: type[Row], *, destination: str, target: str, write: Write, key: tuple[str, ...] | None) -> None:
        if not (isinstance(row, type) and issubclass(row, Row)):
            msg = f"{target}: an output's row is a jf.Row subclass, not {row!r}"
            raise TypeError(msg)
        if not NAME.match(destination):
            msg = f"{target}: destination {destination!r} is lower-case letters, digits and underscores, as the environments file names it"
            raise ValueError(msg)
        if key is not None and not key:
            msg = f"{target}: a key names at least one column; leave key out for an output without one"
            raise ValueError(msg)
        self.row = row
        self.destination = destination
        self.target = target
        self.write = write
        self.key = tuple(key or ())
        self._name: str | None = None
        _check_columns(row, self.key, what=f"{target}: its key")

    @property
    def name(self) -> str:
        if self._name is None:
            msg = "an output is named by its attribute on a job's Outputs class; this one is not on one"
            raise TypeError(msg)
        return self._name

    @property
    def write_label(self) -> str:
        return type(self.write).__name__

    @property
    def rerun_safe(self) -> bool:
        """Whether publishing the same rows twice leaves the destination as publishing them once."""
        return not isinstance(self.write, Append)

    def __set_name__(self, owner: type, name: str) -> None:
        if not NAME.match(name):
            msg = f"{owner.__qualname__}.{name}: an output's name is lower-case letters, digits and underscores"
            raise TypeError(msg)
        self._name = name

    @overload
    def __get__(self, instance: None, owner: type) -> Self: ...
    @overload
    def __get__(self, instance: Outputs, owner: type) -> pd.DataFrame: ...
    @overload
    def __get__(self, instance: object, owner: type) -> Self: ...
    def __get__(self, instance: object, owner: type) -> Self | pd.DataFrame:
        return instance.values[self.name] if isinstance(instance, Outputs) else self  # noqa: PD011 -- Outputs.values is a mapping


class Table(Output):
    """A table in a SQL destination, or a `parquet-table` in dev."""

    kind: OutputKind = "table"

    def __init__(self, row: type[Row], *, destination: str, table: str, write: Write, key: tuple[str, ...] | None = None) -> None:
        if not TABLE_NAME.match(table):
            msg = f"{table}: a table is TABLE or SCHEMA.TABLE, letters, digits, underscores and $, never quoted"
            raise ValueError(msg)
        if not isinstance(write, ReplaceWhere | Upsert | Replace | Append):
            msg = f"{table}: write is ReplaceWhere(...), Upsert(), Replace() or Append(), not {write!r}"
            raise TypeError(msg)
        super().__init__(row, destination=destination, target=table, write=write, key=key)
        self.table = table
        found = {column.name: column for column in columns(row)}
        match write:
            case Upsert() if not self.key:
                msg = f"{table}: Upsert() matches rows by the table's key: give key=('id', ...)"
                raise ValueError(msg)
            case ReplaceWhere(date=column, matching=matching):
                if column is not None and (column not in found or found[column].kind not in {"date", "datetime"}):
                    msg = f"{table}: ReplaceWhere(date={column!r}) needs a date or datetime column of {row.__name__}"
                    raise ValueError(msg)
                _check_columns(row, matching, what=f"{table}: ReplaceWhere(matching=...)")
                if nullable := [name for name in matching if found[name].nullable]:
                    msg = f"{table}: ReplaceWhere(matching=...) columns may not be null, since null matches nothing: {nullable}"
                    raise ValueError(msg)
            case _:
                pass
        if nullable := [name for name in self.key if found[name].nullable]:
            msg = f"{table}: its key's columns may not be null, but {nullable} are `| None`"
            raise ValueError(msg)


class FileSink(Output):
    """A `.parquet` or `.csv` file under a `file` destination's root, written atomically. `path` may format the run's
    date, as `valuations/{as_of_date}.csv`. `Replace()` rewrites the file; `Append()` adds the run's rows."""

    kind: OutputKind = "file"

    def __init__(self, row: type[Row], *, destination: str, path: str, write: FileWrite, key: tuple[str, ...] | None = None) -> None:
        if not isinstance(write, Append | Replace):
            msg = f"{path}: a FileSink is written with Replace() or Append(), not {write!r}"
            raise TypeError(msg)
        if not path.lower().endswith(FILE_SUFFIXES):
            msg = f"{path}: a FileSink writes {' or '.join(FILE_SUFFIXES)}, by the path's suffix"
            raise ValueError(msg)
        if path.startswith(("/", "\\")) or "://" in path or _WINDOWS_DRIVE.match(path) or ".." in re.split(r"[/\\]", path):
            msg = f"{path}: a FileSink's path is relative to its destination's root"
            raise ValueError(msg)
        super().__init__(row, destination=destination, target=path, write=write, key=key)
        self.path = path


def _check_columns(row: type[Row], names: tuple[str, ...], *, what: str) -> None:
    declared = [column.name for column in columns(row)]
    if unknown := [name for name in names if name not in declared]:
        msg = f"{what} names columns {row.__name__} does not have: {unknown}"
        raise ValueError(msg)


class Outputs:
    """Base for a job's `Outputs`: each class attribute that is a `Table` or a `FileSink` is one the job writes,
    published in the order declared. The transform returns an instance with every output: `Outputs(positions=frame)`."""

    def __init__(self, **values: object) -> None:
        declared = self.declared()
        if missing := [name for name in declared if name not in values]:
            msg = f"{type(self).__qualname__} is missing outputs {missing}: give every output it declares"
            raise TypeError(msg)
        if unknown := sorted(set(values) - set(declared)):
            msg = f"{type(self).__qualname__} declares no outputs named {unknown}; it declares {list(declared)}"
            raise TypeError(msg)
        if wrong := {name: type(value).__name__ for name, value in values.items() if not isinstance(value, pd.DataFrame)}:
            msg = f"each output's value is a DataFrame, and {wrong} are not"
            raise TypeError(msg)
        self.values: dict[str, pd.DataFrame] = {name: value for name, value in values.items() if isinstance(value, pd.DataFrame)}

    @classmethod
    def declared(cls) -> dict[str, Output]:
        """Every output, in the order declared, which is the order they publish in."""
        return {value.name: value for klass in reversed(cls.__mro__) for value in vars(klass).values() if isinstance(value, Output)}
