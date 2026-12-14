"""A run, and what is done with one afterwards: `run`, `replay`, `regress` and `compare_writes`, which the command
line and `job_framework.api` share. Every run takes the same steps, each of which can stop it with its exit code:

1. Read the params, strictly, and check that the run gives the `as_of_date` every query and path names (exit 1).
2. Check each destination's kind, and describe each destination table against its row: a table that drifted fails the
   run before anything loads (exit 5; exit 1 for a destination a publishing run cannot open).
3. Load the inputs, binding the run's `as_of_date` and the params an input opts into (`bind_params=`); a fixture,
   data folder or saved run answers what it holds first (exit 3 not ready, 4 unavailable, 5 invalid).
4. Run the transform, conform each output to its row, check the writes, and run the job's `check` on the conformed
   outputs (exit 5; exit 1 for a transform or check that raised unexpectedly).
5. Save the snapshot as its mode says (`on_failure` by default: `run.json` and `params.json`, and the frames only for
   a run that failed).
6. Publish, if asked and nothing gave a reason not to, step by step in the order the outputs are declared (exit 6
   when some steps committed and one failed). Under `on_failure`, a publish that fails saves the frames then."""

import json
import logging
import string
import traceback
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from typing import cast

import pandas as pd
import pyarrow as pa
from fi_core import environments
from fi_core.data import Bind, FileQuery, ScopeBind, frame, sql_binds
from fi_core.data.graph import Compute
from fi_core.data.layers import FolderLayer, Layer, Patches, SnapshotLayer, answering
from fi_core.data.loader import Loaded, Loader, load_all
from fi_core.diff import FrameDiff, diff_frames
from fi_core.environments import FILE, repo_root
from fi_core.errors import ExitCode, RunError
from fi_core.files import FileSource
from fi_core.logs import bind, failure, timed, utc_now
from fi_core.params import apply_overrides
from fi_core.storage import Root
from pydantic import ValidationError

from job_framework import changes, publish, snapshots
from job_framework.changes import Planned, Writes
from job_framework.contract import Job, JobError
from job_framework.inputs import AS_OF_DATE, Inputs, bound_params_of
from job_framework.outputs import FileSink, Output
from job_framework.params import Params
from job_framework.snapshots import PublishRecord, RunRecord, Snapshot, SnapshotMode, Status
from job_framework.version import VERSION

log = logging.getLogger(__name__)
DEFAULT_SNAPSHOT_MODE: SnapshotMode = "on_failure"


@dataclass(frozen=True)
class Request:
    as_of_date: date | None = None
    params: str | None = None
    """The params as JSON text; None: the job's defaults."""
    params_source: str | None = None
    overrides: Mapping[str, object] = field(default_factory=dict)
    """`--param key=value` (strings from the command line, or typed values from `api.py`)."""
    layers: tuple[Path, ...] = ()
    """Folders that answer the datasets they hold, as a fixture: the first that holds one wins."""
    patches: tuple[Path, ...] = ()
    from_run: Snapshot | None = None
    """A saved run whose inputs answer every dataset it read."""
    replay_of: str | None = None
    labels: Mapping[str, str] = field(default_factory=dict)
    publish: bool = False
    snapshot_mode: SnapshotMode | None = None
    """None: `on_failure`."""
    git_sha: str | None = None
    image: str | None = None


@dataclass(frozen=True)
class Runtime:
    """What a run opens, and where it saves: by default the environment's sources and destinations."""

    environment: environments.Environment | None
    snapshot_root: Root | None
    environ: Mapping[str, str] | None = None
    clock: Callable[[], datetime] = utc_now
    load_deadline_s: float | None = None
    open_loader: Callable[[], AbstractContextManager[Loader]] | None = None
    """For a test: the loader to load through, instead of the environment's sources."""
    open_destination: publish.Opener | None = None
    """For a test: the destinations to publish to, instead of the environment's."""

    def loader(self) -> AbstractContextManager[Loader]:
        if self.open_loader is not None:
            return self.open_loader()
        return environments.open_loader(self.environment, environ=self.environ, deadline_s=self.load_deadline_s)

    def destination(self, name: str) -> AbstractContextManager[object]:
        if self.open_destination is not None:
            return self.open_destination(name)
        if self.environment is None:
            msg = f"destination {name!r} needs an environment: set FI_ENVIRONMENT, and define it in the environments file"
            raise RunError(msg)
        return environments.open_destination(self.environment, name, environ=self.environ)


@dataclass(frozen=True)
class Result:
    record: RunRecord
    snapshot: Snapshot | None
    inputs: dict[str, pd.DataFrame] = field(default_factory=dict)
    planned: dict[str, Planned] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.record.status in {"checked", "published"}

    @property
    def exit_code(self) -> int:
        return self.record.exit_code if self.record.exit_code is not None else ExitCode.OK if self.ok else ExitCode.ERROR


class _Stop(Exception):  # noqa: N818 -- not an error: a step that ends the run with its record
    def __init__(self, record: RunRecord) -> None:
        super().__init__(record.status)
        self.record = record


def read_params(job: Job, text: str | None, overrides: Mapping[str, object]) -> tuple[Params | None, str | None]:
    """The params, validated strictly, and their JSON, which the snapshot keeps; None for a job without params."""
    if job.params is None:
        if overrides or text is not None:
            msg = f"{job.name} declares no Params, so it takes no --params or --param"
            raise JobError(msg)
        return None, None
    base: dict[str, object] = {}
    if text is not None:
        base = dict(json.loads(job.params.model_validate_json(text).model_dump_json()))
    elif (default := job.default_params()) is not None:
        base = dict(json.loads(default.model_dump_json()))
    if overrides:
        base = apply_overrides(job.params, base, overrides, name=job.name)
    params = job.params.model_validate_json(json.dumps(base))
    return params, params.model_dump_json(indent=2)


def run(job: Job, request: Request, runtime: Runtime) -> Result:
    """Run `job` once, as `request` says. Never raises for what a run can fail at: the record says, with its exit code."""
    run_id = snapshots.new_run_id()
    bind(run_id=run_id, job=job.name)
    mode = request.snapshot_mode or DEFAULT_SNAPSHOT_MODE
    base = RunRecord(
        run_id=run_id, job=job.name, module=job.module, version=VERSION, git_sha=request.git_sha, image=request.image, started_at=runtime.clock(),
        environment=runtime.environment.name if runtime.environment is not None else None, as_of_date=request.as_of_date, params_source=request.params_source,
        labels=dict(request.labels), layers=[*map(str, request.layers), *([f"run:{request.from_run.run_id}"] if request.from_run else [])],
        patches=[str(path) for path in request.patches], replay_of=request.replay_of, snapshot_mode=mode, status="failed",
        owner=job.meta.owner if isinstance(job.meta.owner, str) else job.meta.owner.team if job.meta.owner is not None else None,
    )  # fmt: skip
    log.info("started", extra={"as_of_date": request.as_of_date, "environment": base.environment, "version": VERSION, "publish": request.publish, "snapshot_mode": mode})
    try:
        result = _run(job, request, runtime, base)
    except _Stop as stop:
        result = _finish(stop.record, runtime, None, _NO_FRAMES, loaded={}, planned={})
    except Exception as error:  # noqa: BLE001 -- failure() logs it, with its traceback where it is a bug
        failure(log, "the run failed", error)
        record = base.model_copy(update={"error": _headline(error), "exit_code": ExitCode.of(error), "finished_at": runtime.clock()})
        try:
            result = _finish(record, runtime, None, _NO_FRAMES, loaded={}, planned={})
        except Exception:
            log.exception("could not save the failed run's record")
            result = Result(record, None)
    log.info("run summary", extra={"status": result.record.status, "exit_code": result.record.exit_code, "reasons": len(result.record.reasons), "error": result.record.error})
    return result


def run_scope(job: Job, as_of_date: date | None, params: Params | None) -> dict[str, Bind]:
    """The binds every input's query may name: the run's `as_of_date`, and the params an input binds (`bind_params=`),
    each a scalar a driver binds (`str`, `int`, `float`, `date`, `datetime`), or a list of one kind of them."""
    scope: dict[str, Bind] = {AS_OF_DATE: as_of_date} if as_of_date is not None else {}
    names = job.query_bound_params()
    if names and params is None:
        msg = f"{job.name}'s inputs bind params {list(names)}, and the run has none"
        raise JobError(msg)
    for name in names:
        scope[name] = _bind_value(name, getattr(params, name))
    return scope


_SCALARS: tuple[type, ...] = (str, int, float, datetime, date)


def _scalar_kind(value: object) -> type | None:
    return None if isinstance(value, bool) else next((kind for kind in _SCALARS if isinstance(value, kind)), None)


def _bind_value(name: str, value: object) -> Bind:
    """A param's value as a bind: an enum as its value, a list as a tuple of one kind of scalar."""
    if isinstance(value, Enum):
        value = value.value
    if value is None:
        msg = f"param {name} is None, and an input binds it: give it a value"
        raise JobError(msg)
    if isinstance(value, list | tuple | set | frozenset):
        items = [item.value if isinstance(item, Enum) else item for item in (sorted(value, key=str) if isinstance(value, set | frozenset) else value)]
        kinds = {_scalar_kind(item) for item in items}
        if None in kinds or len(kinds) > 1:
            msg = f"param {name} binds as a list of one kind of str, int, float, date or datetime, not {value!r}"
            raise JobError(msg)
        return cast("Bind", tuple(items))
    if _scalar_kind(value) is None:
        msg = f"param {name} is a {type(value).__name__}, which a query cannot bind: give a str, int, float, date or datetime, or a list of one of them"
        raise JobError(msg)
    return cast("Bind", value)


def _layers(request: Request) -> list[Layer]:
    layers: list[Layer] = [FolderLayer(Root.at(folder)) for folder in request.layers]
    if request.from_run is not None:
        layers.append(SnapshotLayer(request.from_run.root))
    return layers


def _load(job: Job, request: Request, runtime: Runtime, scope: Mapping[str, Bind]) -> Loaded:
    patches = Patches([Root.at(folder) for folder in request.patches]) if request.patches else None
    with runtime.loader() as loader, timed(log, "loaded inputs"):
        return load_all(loader, job.inputs.declared(), scope, layers=_layers(request), patches=patches)


def load_inputs(job: Job, request: Request, runtime: Runtime) -> Inputs:
    """The job's inputs, loaded as a run loads them: no transform, no snapshot."""
    params, _ = read_params(job, request.params, request.overrides)
    if problems := scope_problems(job, request.as_of_date):
        raise JobError("; ".join(problems))
    loaded = _load(job, request, runtime, run_scope(job, request.as_of_date, params))
    return job.inputs(dict(loaded.frames), as_of_date=request.as_of_date)


def _run(job: Job, request: Request, runtime: Runtime, base: RunRecord) -> Result:
    def stop(code: int, *, reasons: Sequence[str] = (), error: str | None = None) -> _Stop:
        return _Stop(base.model_copy(update={"reasons": list(reasons), "error": error, "exit_code": code, "finished_at": runtime.clock()}))

    try:
        params, params_text = read_params(job, request.params, request.overrides)
        scope = run_scope(job, request.as_of_date, params)
    except (ValidationError, ValueError, LookupError, JobError) as error:
        raise stop(ExitCode.ERROR, error=f"params: {error}") from error
    base = base.model_copy(update={"params_sha256": snapshots.params_digest(params_text) if params_text is not None else None})
    if problems := scope_problems(job, request.as_of_date):
        raise stop(ExitCode.ERROR, reasons=problems)
    if request.publish and base.snapshot_mode == "full" and runtime.snapshot_root is None:
        raise stop(ExitCode.ERROR, error="a run that publishes with snapshot_mode full saves its snapshot first: set JOB_FRAMEWORK_SNAPSHOT_ROOT")
    outputs = job.outputs.declared()
    if problems := _destination_problems(outputs, runtime, publishing=request.publish):
        raise stop(ExitCode.ERROR if problems[0].startswith("config: ") else ExitCode.INVALID_DATA, reasons=problems)
    datasets = job.inputs.declared()
    if request.replay_of is not None and (missing := sorted(set(datasets) - set(answering(_layers(request), datasets)))):
        raise stop(ExitCode.ERROR, error=f"replay lacks saved inputs {missing}: start a new run instead")
    try:
        loaded = _load(job, request, runtime, scope)
    except Exception as error:
        failure(log, "could not load the inputs", error)
        raise stop(ExitCode.of(error), error=_headline(error)) from error
    base = base.model_copy(update={"inputs": dict(loaded.reads)})
    # Shallow copies keep in-place column assignments inside transform/check isolated from loaded.frames.
    inputs = job.inputs({name: data.copy(deep=False) for name, data in loaded.frames.items()}, as_of_date=request.as_of_date)
    planned, reasons, error_text, code = _transform(job, inputs, params, request.as_of_date)
    record = base.model_copy(update={"outputs": {name: snapshots.output_record(entry.output, entry.writes) for name, entry in planned.items()}})
    keys: dict[str, Sequence[str]] = {**{name: dataset.key for name, dataset in datasets.items()}, **{name: output.key for name, output in outputs.items()}}
    frames = _Frames(loaded.tables, {name: entry.writes for name, entry in planned.items() if entry.writes is not None}, keys)
    if reasons or error_text is not None or not request.publish:
        update = {"status": "failed" if reasons or error_text is not None else "checked", "reasons": reasons, "error": error_text, "exit_code": code, "finished_at": runtime.clock()}
        return _finish(record.model_copy(update=update), runtime, params_text, frames, loaded=loaded.frames, planned=planned)
    final, snapshot = _publish_run(job, record.model_copy(update={"status": "publishing", "exit_code": ExitCode.PARTIAL_PUBLISH}), runtime, params_text, frames)
    return Result(final, snapshot, dict(loaded.frames), dict(planned))


@dataclass(frozen=True)
class _Frames:
    """What a snapshot's frames hold: the inputs as loaded, each output's writes, and each one's key."""

    inputs: Mapping[str, pa.Table]
    writes: Mapping[str, Writes]
    keys: Mapping[str, Sequence[str]]


_NO_FRAMES = _Frames({}, {}, {})


def _destination_problems(outputs: Mapping[str, Output], runtime: Runtime, *, publishing: bool) -> list[str]:
    """Every reason the destinations cannot take the run's rows, before anything loads. A destination that cannot be
    opened is a `config:` reason for a run that publishes; one that does not goes on without checking it."""
    try:
        return publish.destination_problems(outputs, runtime.destination)
    except Exception as error:  # noqa: BLE001 -- any failure to open one is a configuration problem
        if publishing:
            return [f"config: {error}"]
        log.info("not checking the destinations, since this run does not publish: %s", error)
        return []


def _publish_run(job: Job, record: RunRecord, runtime: Runtime, params_text: str | None, frames: _Frames) -> tuple[RunRecord, Snapshot | None]:
    """Save the snapshot a publish starts from (its frames too under `full`), publish, and save the final record, with
    the frames under `on_failure` when the publish did not finish."""
    snapshot = None
    if runtime.snapshot_root is not None:
        full = record.snapshot_mode == "full"
        record = record.model_copy(update={"frames_saved": full})
        snapshot = snapshots.write(runtime.snapshot_root, record, params_text, inputs=frames.inputs if full else {}, writes=frames.writes if full else {}, keys=frames.keys)
    outputs = job.outputs.declared()
    publication = publish.Publication(record.run_id, job.name, record.as_of_date, runtime.clock)
    final = _published(record, publish.publish(publication, outputs, frames.writes, runtime.destination), outputs, runtime.clock())
    if snapshot is not None:
        try:
            if final.status != "published" and final.snapshot_mode == "on_failure":
                snapshot.save_frames(frames.inputs, frames.writes, frames.keys)
                final = final.model_copy(update={"frames_saved": True})
            snapshot.save_record(final)
        except Exception:
            log.exception("could not save the run's final record; its publishes stand as they are")
    return final, snapshot


def _published(record: RunRecord, publishes: Mapping[str, PublishRecord], outputs: Mapping[str, Output], at: datetime) -> RunRecord:
    expected = [step.key for step in publish.steps(outputs)]
    done = [key for key in expected if key in publishes and publishes[key].status in {"committed", "skipped"}]
    status: Status
    if len(done) == len(expected):
        status, code = "published", ExitCode.OK
    elif any(entry.status == "committed" for entry in publishes.values()):
        status, code = "partial", ExitCode.PARTIAL_PUBLISH
    else:
        failed = next((entry for entry in publishes.values() if entry.status == "failed"), None)
        status, code = "failed", failed.exit_code if failed is not None and failed.exit_code is not None else ExitCode.ERROR
    error = next((f"{key}: {entry.error}" for key, entry in publishes.items() if entry.error is not None), None)
    return record.model_copy(update={"status": status, "publishes": dict(publishes), "exit_code": code, "error": error, "finished_at": at})


def template_fields(value: str) -> set[str]:
    """The names a template names, as `{as_of_date}`."""
    try:
        return {name.split(".", 1)[0].split("[", 1)[0] for _, name, _, _ in string.Formatter().parse(value) if name is not None and name}
    except ValueError:
        return set()


def query_binds(query: object) -> set[str]:
    """The names a query binds, or a path formats: SQL's binds in either style, and a path's `{fields}`."""
    if isinstance(query, Path):
        return sql_binds(query.read_text(encoding="utf-8")) if query.exists() else set()
    if isinstance(query, FileQuery):
        return template_fields(query.path)
    return sql_binds(query) | template_fields(query) if isinstance(query, str) else set()


def scope_problems(job: Job, as_of_date: date | None) -> list[str]:
    """Each input or file that names `as_of_date`, for a run that has none."""
    if as_of_date is not None:
        return []
    named: list[str] = []
    for name, dataset in job.inputs.declared().items():
        used = {bound for provider in dataset.all_providers().values() for bound in query_binds(provider.query)}
        used |= {item.name for fill in dataset.fills.values() if isinstance(fill, Compute) for item in fill.inputs if isinstance(item, ScopeBind)}
        if AS_OF_DATE in used - set(dataset.needs) - set(bound_params_of(dataset)):
            named.append(name)
    named += [name for name, output in job.outputs.declared().items() if isinstance(output, FileSink) and AS_OF_DATE in template_fields(output.path)]
    return [f"{name} names {AS_OF_DATE}, and this run has none: run it for one day, with --as-of DATE" for name in named]


def _transform(job: Job, inputs: Inputs, params: Params | None, as_of_date: date | None) -> tuple[dict[str, Planned], list[str], str | None, int]:
    """Each output's writes, every reason not to make them, any unexpected crash error, and the exit code."""
    try:
        with timed(log, "transformed"):
            outputs = job.run_transform(inputs, params)
    except Exception as error:
        if (code := ExitCode.of(error)) != ExitCode.ERROR:
            return {}, [f"{code.outcome.replace('_', ' ')}: {error}"], None, code
        log.exception("the transform raised")
        return {}, [], f"the transform raised {_headline(error)}{_at(error, job.directory)}", ExitCode.ERROR
    planned = changes.plan(outputs, as_of_date)
    reasons = [reason for entry in planned.values() for reason in entry.reasons]
    error_text: str | None = None
    code: int = ExitCode.INVALID_DATA if reasons else ExitCode.OK
    if job.check is not None and (conformed := changes.conformed_outputs(job.outputs, planned)) is not None:
        try:
            found = job.run_check(inputs, conformed, params)
        except Exception as error:
            if (check_code := ExitCode.of(error)) == ExitCode.ERROR:
                log.exception("the job's check raised")
                return planned, reasons, f"the job's check raised {_headline(error)}{_at(error, job.directory)}", ExitCode.ERROR
            reasons.append(f"check: {error}" if check_code == ExitCode.INVALID_DATA else f"check: {check_code.outcome.replace('_', ' ')}: {error}")
            code = check_code if code == ExitCode.OK else code
        else:
            reasons += [f"check: {reason}" for reason in found]
            code = ExitCode.INVALID_DATA if reasons else code
    for reason in reasons:
        log.warning("not writing: %s", reason)
    return planned, reasons, error_text, code


def keeps_frames(mode: SnapshotMode, record: RunRecord) -> bool:
    """Whether a snapshot keeps its Parquet frames: never for a run not ready, which a scheduler polls; otherwise as
    its mode says, `on_failure` keeping them for a run that did not succeed."""
    if record.exit_code == ExitCode.NOT_READY or mode in {"off", "metadata_only"}:
        return False
    return mode == "full" or record.status not in {"checked", "published"}


def _finish(  # noqa: PLR0913 -- the record, and what its snapshot keeps
    record: RunRecord, runtime: Runtime, params_text: str | None, frames: _Frames, *, loaded: Mapping[str, pd.DataFrame], planned: Mapping[str, Planned]
) -> Result:
    keep = keeps_frames(record.snapshot_mode, record)
    record = record.model_copy(update={"frames_saved": keep and bool(frames.inputs or frames.writes)})
    snapshot = None
    if runtime.snapshot_root is not None:
        snapshot = snapshots.write(runtime.snapshot_root, record, params_text, inputs=frames.inputs if keep else {}, writes=frames.writes if keep else {}, keys=frames.keys)
        log.info("saved the snapshot", extra={"snapshot": snapshot.root.location, "frames_saved": record.frames_saved})
    return Result(record, snapshot, dict(loaded), dict(planned))


def _headline(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"


def _at(error: BaseException, directory: Path) -> str:
    """Where in the job's code an error surfaced, as `, at jobs/positions/job.py:14 in transform`."""
    ours = [entry for entry in traceback.extract_tb(error.__traceback__) if Path(entry.filename).resolve().is_relative_to(directory)]
    if not ours:
        return ""
    return f", at {Path(ours[-1].filename).resolve().relative_to(repo_root(directory))}:{ours[-1].lineno} in {ours[-1].name}"


@dataclass(frozen=True)
class Replayed:
    result: Result
    original: RunRecord
    diffs: dict[str, dict[str, FrameDiff]]
    """By output and operation, where the replay's rows differ from the run's."""

    @property
    def same(self) -> bool:
        return not self.diffs and self.result.ok


def replay(  # noqa: PLR0913 -- the run, the request, and where and how to compare
    job: Job, source: Snapshot, request: Request, *, snapshot_root: Root | None, atol: float = 0.0, rtol: float = 0.0, clock: Callable[[], datetime] = utc_now
) -> Replayed:
    """Run a saved run's transform again on its inputs, with the code of the day, and how its writes differ from the
    run's. `request` may change the params and lay data folders and patches over the saved inputs. Reads no source
    and writes to no destination."""
    original = source.record()
    if original.job not in {job.name, job.module}:
        msg = f"run {original.run_id} is a run of {original.job}, not {job.name}"
        raise JobError(msg)
    if not original.frames_saved:
        msg = f"run {original.run_id} saved no Parquet frames (not ready, or kept light by its snapshot mode): run it again instead"
        raise JobError(msg)
    params = request.params if request.params is not None else source.params_json()
    if changed := _changed_bound_params(job, source.params_json(), params, request.overrides):
        msg = f"cannot replay {original.run_id} with changed query-bound params {changed}: the snapshot holds what the original values read; start a new run instead"
        raise JobError(msg)
    replaying = replace(
        request, as_of_date=original.as_of_date, params=params, params_source=request.params_source or f"run:{original.run_id}", from_run=source,
        replay_of=original.run_id, publish=False, labels={**request.labels, "replay_of": original.run_id},
    )  # fmt: skip
    result = run(job, replaying, Runtime(None, snapshot_root, clock=clock, open_loader=layers_only))
    after = {name: entry.writes for name, entry in result.planned.items() if entry.writes is not None}
    diffs = compare_writes(job.outputs.declared(), source.writes(), after, atol=atol, rtol=rtol) if result.ok else {}
    return Replayed(result, original, diffs)


def _changed_bound_params(job: Job, original: str | None, replaying: str | None, overrides: Mapping[str, object]) -> list[str]:
    """The params an input binds whose value a replay changes: it would read other rows, which the snapshot lacks."""
    names = job.query_bound_params()
    if not names:
        return []
    try:
        before, _ = read_params(job, original, {})
        after, _ = read_params(job, replaying, overrides)
    except ValidationError, ValueError, LookupError, JobError:
        return []  # the replay itself fails on params it cannot read
    then = before.model_dump(mode="json") if before is not None else {}
    now = after.model_dump(mode="json") if after is not None else {}
    return [name for name in names if then.get(name) != now.get(name)]


@contextmanager
def layers_only() -> Generator[Loader]:
    """A loader that reads files and nothing else: what a replay and a fixture run load through, so a dataset no
    layer answers fails rather than reaching a database."""
    yield Loader({FILE: FileSource()}, missing=lambda name, reader: f"{reader} reads from {name}, and this run reads only files: give its folder a file for it")


def compare_writes(outputs: Mapping[str, Output], before: Mapping[str, Writes], after: Mapping[str, Writes], *, atol: float = 0.0, rtol: float = 0.0) -> dict[str, dict[str, FrameDiff]]:
    """How two runs' writes differ, by output and operation, matched by each output's key."""
    found: dict[str, dict[str, FrameDiff]] = {}
    for name in dict.fromkeys([*before, *after]):
        old, new = before.get(name, Writes()), after.get(name, Writes())
        key = outputs[name].key if name in outputs else ()
        scopes = [
            pd.DataFrame({"column": [str(w.delete.column)], "day": [str(w.delete.day)]}, dtype="str") if w.delete is not None else pd.DataFrame({"column": [], "day": []}, dtype="str")
            for w in (old, new)
        ]
        if not (difference := diff_frames(scopes[0], scopes[1], key=())).same:
            found.setdefault(name, {})["delete"] = difference
        old_tables, new_tables = old.tables(), new.tables()
        for operation in dict.fromkeys([*old_tables, *new_tables]):
            left = frame(old_tables[operation] if operation in old_tables else new_tables[operation].schema.empty_table())
            right = frame(new_tables[operation] if operation in new_tables else old_tables[operation].schema.empty_table())
            if (difference := _diff(left, right, key if operation != "delete_matching" else (), atol=atol, rtol=rtol)) is not None:
                found.setdefault(name, {})[operation] = difference
    return found


def _diff(left: pd.DataFrame, right: pd.DataFrame, key: Sequence[str], *, atol: float, rtol: float) -> FrameDiff | None:
    """How `right` differs from `left`, or None when it does not; a change of columns is one change."""
    if (columns := [str(column) for column in left.columns]) != (others := [str(column) for column in right.columns]):
        diffs = pd.DataFrame({"key": ["<schema>"], "kind": ["changed"], "column": ["<schema>"], "before": [json.dumps(columns)], "after": [json.dumps(others)]}, dtype="str")
        return FrameDiff(len(left), len(right), 0, 0, 0, 1, {"<schema>": 1}, diffs)
    usable = tuple(column for column in key if column in columns)
    if not len(left) and not len(right):
        return None
    difference = diff_frames(left, right, key=usable if len(usable) == len(key) else (), atol=atol if usable else 0.0, rtol=rtol if usable else 0.0)
    return None if difference.same else difference


@dataclass(frozen=True)
class Regression:
    run_id: str
    diffs: dict[str, dict[str, FrameDiff]]
    reasons: list[str]
    error: str | None = None


def regress(job: Job, root: Root, *, last: int, atol: float = 0.0, rtol: float = 0.0, scratch: Root | None = None) -> tuple[list[Regression], int]:  # noqa: PLR0913 -- replay tolerances and options are keyword-only
    """Replay a job's last `last` original published runs that saved their frames, with the code of the day, and how
    each one's writes differ; and how many published runs were skipped for having no frames. Writes nothing but the
    replays' snapshots in `scratch`."""
    usable: list[Snapshot] = []
    skipped = 0
    for snapshot, record in snapshots.iter_runs(root, job.name):
        if len(usable) == last:
            break
        if record.status == "published" and record.original:
            if record.frames_saved:
                usable.append(snapshot)
            else:
                skipped += 1
    found: list[Regression] = []
    for snapshot in usable:
        try:
            replayed = replay(job, snapshot, Request(), snapshot_root=scratch, atol=atol, rtol=rtol)
        except Exception as error:  # noqa: BLE001 -- one run's failure is reported, and the rest still replay
            found.append(Regression(snapshot.run_id, {}, [], _headline(error)))
            continue
        found.append(Regression(snapshot.run_id, replayed.diffs, replayed.result.record.reasons, replayed.result.record.error))
    return found, skipped
