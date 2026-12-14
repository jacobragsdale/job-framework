"""What a job reads. Each input is a `fi_core.data.Dataset`, declared once as a class attribute of the job's `Inputs`,
whose attribute names it: on the class it is the declaration, and on an instance its frame, so `inputs.trades` is a
`DataFrame` that ty checks and editors complete.

| Factory | Reads |
|---|---|
| `Query(row, source=, sql=)` | a SQL source: `sql` is a `.sql` file beside the job, or inline SQL |
| `File(row, path=)` | `.parquet`, `.csv`, `.json`, `.jsonl` or `.xlsx`, beside the job or under a file source's root |

Every input says what no rows means, `empty="not_ready"` (the data has not landed: exit 3), `"error"` (exit 5) or
`"allow"`, since an empty feed and a quiet day look the same. A query binds the run's `as_of_date` by name, and the
needs `.given(...)` fills. A param binds only where an input opts in with `bind_params=("start_date",)`, as a job that
reads a range declares `start_date` and `end_date` params; a replay refuses to change such a param, since the snapshot
holds what its original value read. A declaration opens nothing, so job code can import it."""

import inspect
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Literal, override

import pandas as pd
from fi_core.data import Dataset, Empty, FileQuery, Provider, Row
from fi_core.data.dataset import Check, FileFormat

AS_OF_DATE = "as_of_date"
"""The run's one scope bind: the business day it is for."""

type Extra = Literal["forbid", "ignore"]
type OnInvalid = Literal["fail", "drop"]


@dataclass(frozen=True, eq=False)
class _InputDataset(Dataset):
    """A job's input: a `Dataset` and the params its query binds. A subclass, so `.given(...)` and naming keep them."""

    bind_params: tuple[str, ...] = ()


def bound_params_of(dataset: Dataset) -> tuple[str, ...]:
    """The params `dataset`'s query binds by name: those its `bind_params=` names, else none."""
    return dataset.bind_params if isinstance(dataset, _InputDataset) else ()


def _bind_names(bind_params: Sequence[str], *, what: str) -> tuple[str, ...]:
    if isinstance(bind_params, str):
        msg = f"{what}: bind_params is a sequence of param names, as ('region',), not the string {bind_params!r}"
        raise TypeError(msg)
    given = tuple(str(name) for name in bind_params)
    if bad := [name for name in given if not name.isidentifier()]:
        msg = f"{what}: bind_params names params by their field names, and {bad} are not names"
        raise ValueError(msg)
    if len(set(given)) != len(given):
        msg = f"{what}: bind_params repeats a name: {list(given)}"
        raise ValueError(msg)
    return given


def _caller_folder() -> Path:
    """The folder of the module that called the factory that called this: where a job's relative paths start."""
    frame = inspect.currentframe()
    caller = frame.f_back.f_back if frame is not None and frame.f_back is not None else None
    found = caller.f_globals.get("__file__") if caller is not None else None
    return Path(str(found)).resolve().parent if found is not None else Path.cwd()


@dataclass(frozen=True)
class _Options:
    empty: Empty
    rename: Mapping[str, str]
    key: tuple[str, ...]
    needs: Mapping[str, object] | None
    extra_columns: Extra
    on_invalid: OnInvalid
    max_invalid: float
    check: Check | None
    max_rows: int | None
    bind_params: Sequence[str]


def _dataset(row: type[Row], source: str, query: str | Path | FileQuery, options: _Options) -> Dataset:
    made = _InputDataset(
        "", row, source=source, query=query, key=options.key, needs=dict(options.needs or {}), empty=options.empty, extra_columns=options.extra_columns,
        on_invalid=options.on_invalid, max_invalid=options.max_invalid, check=options.check, max_rows=options.max_rows,
        bind_params=_bind_names(options.bind_params, what=f"{row.__name__} from {source}"),
    )  # fmt: skip
    if options.rename:  # a Dataset holds a rename on a Provider only
        return replace(made, source=None, query=None, providers={source: Provider(source, query, rename=dict(options.rename))})
    return made


def Query(  # noqa: N802, PLR0913 -- a factory named as the declaration it makes; every option is a keyword
    row: type[Row],
    *,
    source: str,
    sql: str | Path,
    empty: Empty,
    rename: Mapping[str, str] | None = None,
    key: tuple[str, ...] = (),
    needs: Mapping[str, object] | None = None,
    extra_columns: Extra = "forbid",
    on_invalid: OnInvalid = "fail",
    max_invalid: float = 0.01,
    check: Check | None = None,
    max_rows: int | None = None,
    bind_params: Sequence[str] = (),
) -> Dataset:
    """Rows a SQL source selects. `sql` ending in `.sql` is a file, relative to the module that declares it; any other
    text is the SQL itself. It binds by name in the database's own style: `%(as_of_date)s` in SQL Server,
    `:as_of_date` in Oracle. A column the row does not declare is refused (`extra_columns="ignore"` for a wide view)."""
    query: str | Path = sql
    if isinstance(sql, Path) or sql.strip().lower().endswith(".sql"):
        path = Path(sql.strip()) if isinstance(sql, str) else sql
        query = path if path.is_absolute() else _caller_folder() / path
    return _dataset(row, source, query, _Options(empty, rename or {}, key, needs, extra_columns, on_invalid, max_invalid, check, max_rows, bind_params))


def File(  # noqa: N802, PLR0913 -- a factory named as the declaration it makes; every option is a keyword
    row: type[Row],
    *,
    path: str,
    empty: Empty,
    source: str = "file",
    key: tuple[str, ...] = (),
    rename: Mapping[str, str] | None = None,
    extra_columns: Extra = "ignore",
    on_invalid: OnInvalid = "fail",
    max_invalid: float = 0.01,
    check: Check | None = None,
    max_rows: int | None = None,
    bind_params: Sequence[str] = (),
    format: FileFormat | None = None,  # noqa: A002 -- fi_core.data.FileQuery's name for it
    sep: str = ",",
    encoding: str = "utf-8-sig",
    skip_rows: int = 0,
    sheet: str | int = 0,
) -> Dataset:
    """A `.parquet`, `.csv`, `.json`, `.jsonl` or `.xlsx` file. From the `file` source, a relative path is the
    declaring module's; from a file source the environment defines, its root's. `{as_of_date}` in it is the run's date,
    and a dated file that has not landed is not ready (exit 3). `format` reads it as that format whatever its suffix;
    `sep`, `encoding` and `skip_rows` say how to read a CSV, `sheet` and `skip_rows` a workbook."""
    located = str(_caller_folder() / path) if source == "file" and "://" not in path and not Path(path).is_absolute() else path
    query: str | FileQuery = located
    if format is not None or sep != "," or encoding != "utf-8-sig" or skip_rows != 0 or sheet != 0:
        query = FileQuery(located, format=format, sep=sep, encoding=encoding, skip_rows=skip_rows, sheet=sheet)
    return _dataset(row, source, query, _Options(empty, rename or {}, key, None, extra_columns, on_invalid, max_invalid, check, max_rows, bind_params))


class _Naming(dict[str, object]):
    """A class body's namespace that names each dataset as it is assigned, so a later line can read its columns, as
    `.given(ids=positions["security_id"])`, before the class exists. Never mutates a shared `Dataset` in place."""

    @override
    def __setitem__(self, key: str, value: object) -> None:
        if isinstance(value, Dataset) and value.name != key:
            value = replace(value, name=key)
        super().__setitem__(key, value)


class _InputsType(type):
    @classmethod
    @override
    def __prepare__(cls, name: str, bases: tuple[type, ...], /, **kwds: object) -> dict[str, object]:
        return _Naming()


class Inputs(metaclass=_InputsType):
    """Base for a job's `Inputs`: each class attribute that is a `Dataset` is one the job reads. An instance holds the
    loaded frames, by name, and the run's `as_of_date`."""

    def __init__(self, frames: Mapping[str, pd.DataFrame], *, as_of_date: date | None = None) -> None:
        declared = self.declared()
        if missing := sorted(set(declared) - set(frames)):
            msg = f"{type(self).__qualname__} has no frames for {missing}"
            raise TypeError(msg)
        self.frames: Mapping[str, pd.DataFrame] = {name: frames[name] for name in declared}
        self.as_of_date = as_of_date

    @classmethod
    def declared(cls) -> dict[str, Dataset]:
        return {value.name: value for klass in reversed(cls.__mro__) for value in vars(klass).values() if isinstance(value, Dataset)}
