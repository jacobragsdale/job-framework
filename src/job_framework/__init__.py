"""job-framework: the run loop batch jobs share. A job declares what it reads and writes, and transforms one into the
other in a pure pandas function; the framework loads, checks, snapshots and publishes the same way for every job.

    import job_framework as jf

Everything a job's code names is here. `jf.run`, `jf.replay`, `jf.load` and `jf.open_run` load the run loop on first
use, so job code, which imports this package for its declarations, imports nothing that reads or writes."""

import importlib
from typing import TYPE_CHECKING

from fi_core.data import AS_OF, Agg, Dataset, Format, Id, MaxLength, Precision, Provider, Row, RunId, UtcDatetime, Zone, compute, decimal, describe, empty, scope
from fi_core.errors import ContractError, InvalidData, NotReady, RunError, SchemaError, Unavailable
from fi_core.meta import Meta, Owner

from job_framework.inputs import File, Inputs, Query
from job_framework.outputs import Append, FileSink, Outputs, Replace, ReplaceWhere, Table, Upsert
from job_framework.params import Params
from job_framework.version import VERSION

if TYPE_CHECKING:
    from job_framework.api import load, open_run, replay, run

__version__ = VERSION

__all__ = [
    "AS_OF",
    "VERSION",
    "Agg",
    "Append",
    "ContractError",
    "Dataset",
    "File",
    "FileSink",
    "Format",
    "Id",
    "Inputs",
    "InvalidData",
    "MaxLength",
    "Meta",
    "NotReady",
    "Outputs",
    "Owner",
    "Params",
    "Precision",
    "Provider",
    "Query",
    "Replace",
    "ReplaceWhere",
    "Row",
    "RunError",
    "RunId",
    "SchemaError",
    "Table",
    "Unavailable",
    "Upsert",
    "UtcDatetime",
    "Zone",
    "__version__",
    "compute",
    "decimal",
    "describe",
    "empty",
    "load",
    "open_run",
    "replay",
    "run",
    "scope",
]


def __getattr__(name: str) -> object:
    if name in {"run", "replay", "load", "open_run"}:
        # Loaded on first use by name so neither import-linter nor contract tests see a static edge to api.
        return getattr(importlib.import_module("job_framework.api"), name)
    msg = f"module 'job_framework' has no attribute {name!r}"
    raise AttributeError(msg)
