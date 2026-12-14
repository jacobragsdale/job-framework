"""The snapshot of a run, under the snapshot root:

    JOB/RUN_ID/
      run.json                          the record: the request, each input's source, each output's writes, every
                                        reason not to write, and each publish step's outcome
      params.json                       the params, as the run read them
      inputs/NAME.parquet               each input as it loaded, in its row's Arrow schema
      outputs/NAME/OPERATION.parquet    each output's rows: upsert, insert and delete_matching

Its snapshot mode says when the frames (`inputs/`, `outputs/`) are written; `run.json` and `params.json` are written
whenever there is a snapshot root:

| Mode | Frames |
|---|---|
| `on_failure` (the default) | only for a run that failed, its checks or its publish |
| `full` | always, before anything is published |
| `off` (`metadata_only`) | never: such a run does not replay |

Inputs are kept as loaded, never derived frames: a replay runs the transform again on them, with the code of the day.
A run that was not ready keeps no frames, whatever its mode. `run.json` says `"frames_saved"`."""

import hashlib
import logging
import uuid
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from itertools import islice
from typing import Literal

import pyarrow as pa
from fi_core.data import schema_with_key
from fi_core.data.loader import DatasetRead
from fi_core.meta import SnapshotMode
from fi_core.storage import Root
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from job_framework.changes import Removal, Writes
from job_framework.outputs import Output, OutputKind

log = logging.getLogger(__name__)

type Status = Literal["failed", "checked", "publishing", "published", "partial"]
"""`failed`: an error, or a reason not to write; `checked`: every check passed, and the run did not publish;
`publishing`: writes began and have not finished; `published`: every step committed; `partial`: some did and one
failed, which a rerun of the run's day finishes."""
__all__ = ["DeleteRecord", "OutputRecord", "PublishRecord", "RunRecord", "Snapshot", "SnapshotMode", "Status", "find", "iter_runs", "new_run_id", "write"]


class _Record(BaseModel):
    """Base for persisted snapshot records: ignores unknown fields from other versions while staying frozen."""

    model_config = ConfigDict(extra="ignore", frozen=True, validate_default=True, revalidate_instances="always", allow_inf_nan=False, use_attribute_docstrings=True)


class DeleteRecord(_Record):
    column: str | None = None
    day: date | None = None
    matching: bool = False
    """Whether `outputs/NAME/delete_matching.parquet` holds the values it matches."""


class OutputRecord(_Record):
    kind: OutputKind
    destination: str
    target: str
    """The table, or the path."""
    write: str | None = None
    rerun_safe: bool = True
    delete: DeleteRecord | None = None
    rows: dict[str, int] = Field(default_factory=dict)
    """Rows by operation: upsert, insert, delete_matching."""


class PublishRecord(_Record):
    status: Literal["committed", "failed", "skipped"]
    """`skipped`: the environment names the destination `noop`."""
    at: datetime
    counts: dict[str, dict[str, int]] = Field(default_factory=dict)
    """What the destination counted, by output and operation."""
    error: str | None = None
    exit_code: int | None = None


class RunRecord(_Record):
    schema_version: int = 2
    run_id: str
    job: str
    module: str
    version: str
    """The job-framework version it ran with."""
    git_sha: str | None = None
    image: str | None = None
    environment: str | None = None
    """The environments file's section it ran in, as `dev` or `prod`."""
    started_at: datetime
    finished_at: datetime | None = None
    as_of_date: date | None = None
    """The business day it ran for; None for a run without one."""
    params_source: str | None = None
    params_sha256: str | None = None
    labels: dict[str, str] = Field(default_factory=dict)
    layers: list[str] = Field(default_factory=list)
    """Folders and runs that answered datasets before their sources, as a fixture."""
    patches: list[str] = Field(default_factory=list)
    replay_of: str | None = None
    snapshot_mode: SnapshotMode = "full"
    status: Status
    inputs: dict[str, DatasetRead] = Field(default_factory=dict)
    """How each input was read: its source and provider, or the layer that answered it, and its rows."""
    outputs: dict[str, OutputRecord] = Field(default_factory=dict)
    reasons: list[str] = Field(default_factory=list)
    """Every reason the run may not write: from the destinations, the outputs and the job's own check."""
    error: str | None = None
    publishes: dict[str, PublishRecord] = Field(default_factory=dict)
    owner: str | None = None
    exit_code: int | None = None
    frames_saved: bool = True

    @property
    def original(self) -> bool:
        """A run of the job as its environment's sources gave it: not a replay, and given no data (a fixture, `--data`,
        `--from-run`) and no patches. Only an original run is `latest` or `prev`, and only one is replayed by `job regress`."""
        return self.replay_of is None and not self.layers and not self.patches

    @property
    def kind(self) -> Literal["run", "replay", "what-if"]:
        return "run" if self.original else "replay" if self.replay_of is not None else "what-if"


def new_run_id() -> str:
    """A UUIDv7: run ids sort by when their runs started."""
    return str(uuid.uuid7())


def params_digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


@dataclass(frozen=True)
class Snapshot:
    root: Root
    """The run's folder."""

    @property
    def run_id(self) -> str:
        return self.root.name

    def record(self) -> RunRecord:
        return RunRecord.model_validate_json((self.root / "run.json").read_bytes())

    def params_json(self) -> str | None:
        file = self.root / "params.json"
        return file.read_bytes().decode() if file.exists() else None

    def writes(self) -> dict[str, Writes]:
        """Each output's writes, as the run computed them."""
        return {name: self._writes(name, output) for name, output in self.record().outputs.items()}

    def _writes(self, name: str, output: OutputRecord) -> Writes:
        def table(operation: str) -> pa.Table | None:
            return (self.root / "outputs" / name / f"{operation}.parquet").read_arrow_table() if operation in output.rows else None

        removal = None
        if (record := output.delete) is not None:
            removal = Removal(record.column, record.day, table("delete_matching") if record.matching else None)
        return Writes(removal, table("upsert"), table("insert"))

    def save_record(self, record: RunRecord) -> None:
        (self.root / "run.json").write_bytes(record.model_dump_json(indent=2).encode())

    def save_frames(self, inputs: Mapping[str, pa.Table], writes: Mapping[str, Writes], keys: Mapping[str, Sequence[str]]) -> None:
        """Write the run's frames into its snapshot after the fact, as a run whose publish failed does under
        `on_failure`. Its record is the caller's to save, with `frames_saved`."""
        _write_frames(self.root, inputs, writes, keys)


def output_record(output: Output, writes: Writes | None) -> OutputRecord:
    """What a run records of one output: where it writes, how, and its rows by operation."""
    found = OutputRecord(kind=output.kind, destination=output.destination, target=output.target, write=output.write_label, rerun_safe=output.rerun_safe)
    if writes is None:
        return found
    delete = None if (removal := writes.delete) is None else DeleteRecord(column=removal.column, day=removal.day, matching=removal.matching is not None)
    return found.model_copy(update={"delete": delete, "rows": {operation: table.num_rows for operation, table in writes.tables().items()}})


def write(root: Root, record: RunRecord, params_json: str | None, *, inputs: Mapping[str, pa.Table], writes: Mapping[str, Writes], keys: Mapping[str, Sequence[str]]) -> Snapshot:  # noqa: PLR0913 -- the record and each kind of file the snapshot holds
    """Write a run's snapshot whole, under a hidden name moved into place, and return it. `keys` are each input's and
    output's key, by name, recorded in its Parquet metadata. What fails here leaves nothing."""
    final = root / record.job / record.run_id
    staging = root / record.job / f".{record.run_id}.tmp"
    staging.make_dir()
    try:
        if params_json is not None:
            (staging / "params.json").write_bytes(params_json.encode())
        _write_frames(staging, inputs, writes, keys)
        (staging / "run.json").write_bytes(record.model_dump_json(indent=2).encode())
        staging.move_to(final)
    except BaseException:
        if staging.exists():
            staging.delete_dir()
        raise
    return Snapshot(final)


def _write_frames(folder: Root, inputs: Mapping[str, pa.Table], writes: Mapping[str, Writes], keys: Mapping[str, Sequence[str]]) -> None:
    files = [(folder / "inputs" / f"{name}.parquet", _with_key(table, keys.get(name, ()))) for name, table in inputs.items()]
    files += [
        (folder / "outputs" / name / f"{operation}.parquet", _with_key(table, keys.get(name, ()) if operation != "delete_matching" else ()))
        for name, entry in writes.items()
        for operation, table in entry.tables().items()
    ]
    for parent in {target.parent.path: target.parent for target, _ in files}.values():
        parent.make_dir()
    for target, table in files:
        target.write_arrow_table(table)


def _with_key(table: pa.Table, key: Sequence[str]) -> pa.Table:
    return table.replace_schema_metadata(schema_with_key(table.schema, key).metadata) if key else table


def iter_runs(root: Root, job: str | None = None) -> Iterator[tuple[Snapshot, RunRecord]]:
    """Snapshots and records newest first. Folders without a `run.json` are skipped; corrupt records with a warning."""
    folders = [root / job] if job is not None else [child for child in root.children() if child.is_dir() and not child.name.startswith(".")]
    candidates = [run for folder in folders if folder.exists() for run in folder.children() if not run.name.startswith(".")]
    for run in sorted(candidates, key=lambda entry: entry.name, reverse=True):
        try:
            record = RunRecord.model_validate_json((run / "run.json").read_bytes())
        except FileNotFoundError:
            continue
        except (OSError, ValidationError, ValueError) as error:
            log.warning("skipping unreadable snapshot %s: %s", run.location, error)
            continue
        yield Snapshot(run), record


def find(root: Root, reference: str, job: str | None = None) -> Snapshot:
    """A run by its id, or `latest` or `prev` (the original run before it): any job's, unless `job` is given."""
    if reference in {"latest", "prev"}:
        originals = (snapshot for snapshot, record in iter_runs(root, job) if record.original)
        found = next(islice(originals, 0 if reference == "latest" else 1, None), None)
        if found is None:
            msg = f"no {reference} run{f' of {job}' if job is not None else ''} under {root.location} (replays and runs on given data do not count)"
            raise LookupError(msg)
        return found
    for folder in [root / job] if job is not None else root.children():
        if (candidate := folder / reference).is_dir() and (candidate / "run.json").exists():
            return Snapshot(candidate)
    msg = f"no run {reference} under {root.location}: is it the right snapshot root?"
    raise LookupError(msg)
