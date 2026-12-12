"""A run, and what is done with one afterwards: `run`, `replay`, `resume`, `regress` and `compare_writes`, which the
command line and `job_framework.api` share. Every run takes the same steps, each of which can stop it with its exit
code:

1. Read the params, strictly, and check the scope every query and path names (exit 1).
2. Check each destination's configuration and kind, and describe each destination table and ledger against its row: a
   table that drifted fails the run before anything loads (exit 5; exit 1 for a destination the environment does not
   define or defines with the wrong kind).
3. Load the inputs: each SQL source in one read-only transaction, so every query of it sees one moment; a fixture,
   data folder or saved run answers what it holds first (exit 3 not ready, 4 unavailable, 5 invalid).
4. Run the transform, conform each output to its row, check the writes, and run the job's `check` on the conformed
   outputs (exit 5; exit 1 for a transform or check that raised unexpectedly).
5. Save the snapshot.
6. Publish, if asked and nothing gave a reason not to (exit 6 when some destinations committed and one failed).

`fi_core.status.Tracker` writes the run's phase as it goes, `started`, `loaded`, `publishing`, `done`, whatever ends
it; once publishing has begun it never reports that nothing was written. Its `recover_cmd` is set while `job resume`
can finish the run's publish, and only then.

One process publishes a run at a time: `job run --publish` and `job resume` hold `publish.lock` in the run's folder.
A process that dies without unwinding (SIGKILL, out of memory) leaves it, for a person to delete once that process is
gone and the destinations are checked."""

import json
import logging
import math
import os
import string
import traceback
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
from fi_core import environments
from fi_core.data import Dataset, Http, Provider, ScopeBind, Writer, frame, sql_binds
from fi_core.data.graph import Compute
from fi_core.data.layers import FolderLayer, Layer, Patches, SnapshotLayer, answering
from fi_core.data.loader import Loader, load_all
from fi_core.data.row import schema_key
from fi_core.data.shadow import ShadowReport
from fi_core.diff import DIFF_COLUMNS, FrameDiff, diff_frames
from fi_core.environments import FILE
from fi_core.errors import ExitCode, RunError
from fi_core.files import FileSource
from fi_core.logs import bind, failure, timed, utc_now
from fi_core.manifest import repo_root
from fi_core.params import apply_overrides
from fi_core.status import SideEffects, Tracker
from fi_core.storage import Root, held
from pydantic import ValidationError

from job_framework import changes, publish, snapshots
from job_framework.changes import Planned, Removal, Writes
from job_framework.contract import Job, JobError
from job_framework.inputs import Inputs
from job_framework.interval import AS_OF_DATE, SCOPE_BINDS, Interval
from job_framework.outputs import FileSink, HttpSink, Output, OutputKind, ReplaceWhere, TableOutput
from job_framework.params import Params
from job_framework.runtime import ledger_name, resolve_environ
from job_framework.snapshots import PublishRecord, RunRecord, Snapshot, SnapshotMode, Status
from job_framework.version import FRAMEWORK, VERSION

log = logging.getLogger(__name__)
PUBLISH_LOCK = "publish.lock"
"""In a run's folder while a process publishes it."""

_TABLE_DEST_KINDS = frozenset({"mssql", "mssql-table", "oracle", "parquet-table"})
_EXPECTED_KINDS: dict[OutputKind, frozenset[str]] = {"table": _TABLE_DEST_KINDS, "file": frozenset({"file"}), "http": frozenset({"http"})}


@dataclass(frozen=True)
class Request:
    interval: Interval | None = None
    params: str | None = None
    """The params as JSON text; None: the job's defaults."""
    params_source: str | None = None
    overrides: Mapping[str, object] = field(default_factory=dict)
    """`--param key=value` (strings from CLI, or typed Python values from `api.py`)."""
    layers: tuple[Path, ...] = ()
    """Folders that answer the datasets they hold, as a fixture: the first that holds one wins."""
    patches: tuple[Path, ...] = ()
    from_run: Snapshot | None = None
    """A saved run whose inputs answer every dataset it read."""
    replay_of: str | None = None
    labels: Mapping[str, str] = field(default_factory=dict)
    publish: bool = False
    again: bool = False
    snapshot_mode: SnapshotMode = "full"
    git_sha: str | None = None
    image: str | None = None
    status_path: Path | None = None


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

    def effective_environ(self) -> Mapping[str, str] | None:
        return resolve_environ(self.environment, self.environ)

    def loader(self) -> AbstractContextManager[Loader]:
        if self.open_loader is not None:
            return self.open_loader()
        return environments.open_loader(self.environment, environ=self.effective_environ(), deadline_s=self.load_deadline_s)

    def destination(self, name: str) -> AbstractContextManager[object]:
        if self.open_destination is not None:
            return self.open_destination(name)
        if self.environment is None:
            msg = f"destination {name!r} needs an environment: set FI_ENVIRONMENT, and define it in the environments file"
            raise RunError(msg)
        return environments.open_destination(self.environment, name, environ=self.effective_environ())

    def unopenable(self, destination: str) -> list[str]:
        """Every reason `destination` cannot open here, found without opening it."""
        if self.open_destination is not None:
            return []
        if self.environment is None:
            return [f"destination {destination!r} needs an environment: set FI_ENVIRONMENT, and define it in the environments file"]
        return environments.preflight(self.environment, destinations=[destination], environ=self.effective_environ())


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

    def writes(self, output: str) -> Writes | None:
        return self.planned[output].writes if output in self.planned else None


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
    """Run `job` once, as `request` says. Never raises for what a run can fail at: the record says, with its exit
    code; the termination status says too, whatever ends it."""
    run_id = snapshots.new_run_id()
    bind(run_id=run_id, job=job.name)
    tracker = Tracker(FRAMEWORK, job.name, partition=request.interval.partition if request.interval else None, run_id=run_id, path=request.status_path)
    tracker.start()
    base = RunRecord(
        run_id=run_id,
        job=job.name,
        module=job.module,
        version=VERSION,
        git_sha=request.git_sha,
        image=request.image,
        started_at=runtime.clock(),
        environment=runtime.environment.name if runtime.environment is not None else None,
        interval=str(request.interval) if request.interval else None,
        params_source=request.params_source,
        labels=dict(request.labels),
        layers=[*map(str, request.layers), *([f"run:{request.from_run.run_id}"] if request.from_run else [])],
        patches=[str(path) for path in request.patches],
        replay_of=request.replay_of,
        from_run=request.from_run.run_id if request.from_run else None,
        again=request.again,
        snapshot_mode=request.snapshot_mode,
        status="failed",
        owner=job.meta.owner.team,
        tier=job.meta.tier,
    )
    log.info("started", extra={"interval": base.interval, "environment": base.environment, "version": VERSION, "publish": request.publish})
    try:
        result = _run(job, request, runtime, base, tracker)
    except _Stop as stop:
        result = _finish(stop.record, runtime, None, {}, {}, request.snapshot_mode)
    except Exception as error:  # noqa: BLE001 -- failure() logs it, with its traceback where it is a bug
        failure(log, "the run failed", error)
        record = base.model_copy(update={"error": _headline(error), "exit_code": ExitCode.of(error), "failure_kind": _kind(ExitCode.of(error)), "finished_at": runtime.clock()})
        try:
            result = _finish(record, runtime, None, {}, {}, request.snapshot_mode)
        except Exception:
            log.exception("could not save the failed run's record")
            result = Result(record, None)
    except BaseException as error:
        tracker.done(ExitCode.ERROR, summary=f"stopped: {_headline(error)}")
        raise
    _summary(result.record)
    _done(tracker, result.record)
    return result


def _run(job: Job, request: Request, runtime: Runtime, base: RunRecord, tracker: Tracker) -> Result:
    def stop(code: int, *, reasons: Sequence[str] = (), error: str | None = None) -> _Stop:
        return _Stop(base.model_copy(update={"reasons": list(reasons), "error": error, "exit_code": code, "failure_kind": _kind(code), "finished_at": runtime.clock()}))

    try:
        params, params_text = read_params(job, request.params, request.overrides)
    except (ValidationError, ValueError, LookupError, JobError) as error:
        raise stop(ExitCode.ERROR, error=f"params: {error}") from error
    base = base.model_copy(update={"params_sha256": snapshots.params_digest(params_text) if params_text is not None else None})
    datasets = job.inputs.declared()
    if problems := scope_problems(job, request.interval):
        raise stop(ExitCode.ERROR, reasons=problems)
    outputs = job.outputs.declared()
    specs = check_destinations(outputs, runtime, publishing=request.publish)
    if specs:
        raise stop(ExitCode.INVALID_DATA if not any(reason.startswith("config: ") for reason in specs) else ExitCode.ERROR, reasons=specs)
    layers: list[Layer] = [FolderLayer(Root.at(folder)) for folder in request.layers]
    if request.from_run is not None:
        layers.append(SnapshotLayer(request.from_run.root))
        if request.replay_of is not None:
            supplied = answering(layers, datasets)
            if missing := sorted(dataset.name for dataset in datasets.values() if dataset.name not in supplied):
                raise stop(ExitCode.ERROR, error=f"replay lacks saved inputs {missing}. Supply them explicitly or start a new run.")
    patches = Patches([Root.at(folder) for folder in request.patches]) if request.patches else None
    scope = request.interval.binds() if request.interval is not None else {}
    try:
        with runtime.loader() as loader, _one_moment(loader, datasets, layers) as scoped, timed(log, "loaded inputs"):
            loaded = load_all(scoped, datasets, scope, layers=layers, patches=patches)
    except Exception as error:
        failure(log, "could not load the inputs", error)
        raise stop(ExitCode.of(error), error=_headline(error)) from error
    tracker.loaded()
    base = base.model_copy(update={"inputs": dict(loaded.reads)})
    # Shallow copies keep in-place column assignments inside transform/check isolated from loaded.frames.
    inputs = job.inputs({name: data.copy(deep=False) for name, data in loaded.frames.items()}, interval=request.interval)
    planned, reasons, error_text, code = _transform(job, inputs, params, request.interval)
    record = base.model_copy(update={"outputs": {name: _output_record(entry) for name, entry in planned.items()}})
    arrow_inputs = dict(loaded.tables)
    input_keys = {name: dataset.key for name, dataset in datasets.items()}
    output_keys = {name: output.key for name, output in outputs.items()}
    failed_transform = bool(reasons or error_text is not None)
    if failed_transform or not request.publish:
        done = record.model_copy(
            update={"status": "failed" if failed_transform else "checked", "reasons": reasons, "error": error_text, "exit_code": code, "failure_kind": _kind(code), "finished_at": runtime.clock()}
        )
        return _finish(done, runtime, params_text, arrow_inputs, planned, request.snapshot_mode, frames=loaded.frames, shadow=loaded.shadow, input_keys=input_keys, output_keys=output_keys)
    publishing = record.model_copy(update={"status": "publishing", "exit_code": ExitCode.PARTIAL_PUBLISH, "failure_kind": "publishing"})
    saved = _finish(publishing, runtime, params_text, arrow_inputs, planned, "full", frames=loaded.frames, shadow=loaded.shadow, input_keys=input_keys, output_keys=output_keys)
    if saved.snapshot is None:
        raise stop(ExitCode.ERROR, error="a run that publishes saves its snapshot first: set JOB_FRAMEWORK_SNAPSHOT_ROOT, or snapshot_root in the environment")
    return _publish_saved(job, saved, request, runtime, tracker)


def _publish_saved(job: Job, saved: Result, request: Request, runtime: Runtime, tracker: Tracker) -> Result:
    snapshot = saved.snapshot
    if snapshot is None:  # pragma: no cover -- checked by caller
        return saved
    tracker.recover_cmd = f"job resume {saved.record.run_id}"  # from here a process that dies leaves a publish to finish
    tracker.publishing()
    in_memory_writes = {name: entry.writes for name, entry in saved.planned.items() if entry.writes is not None}
    try:
        with held(snapshot.root / PUBLISH_LOCK):
            final = _publish(job, saved.record, snapshot, runtime, again=request.again, existing={}, writes=in_memory_writes)
        if not keeps_frames(request.snapshot_mode, final):
            snapshot.drop_frames()  # kept while publishing, which a resume needs; published, the mode applies
            final = final.model_copy(update={"frames_saved": False})
            snapshot.save_record(final)
    except Exception as error:  # noqa: BLE001 -- the snapshot exists: only its record changes, and it stays a publish to resume
        failure(log, "could not finish publishing", error)
        final = snapshot.record().model_copy(update={"error": _headline(error), "finished_at": runtime.clock()})
        snapshot.save_record(final)
    return replace(saved, record=final)


def _publish(  # noqa: PLR0913 -- the run, where it left off, and optional in-memory writes
    job: Job, record: RunRecord, snapshot: Snapshot, runtime: Runtime, *, again: bool, existing: Mapping[str, PublishRecord], writes: Mapping[str, Writes] | None = None
) -> RunRecord:
    """Publish a run's writes, from where `existing` left off, saving its record before and after each publish, and
    return its final record. The caller holds the run's `publish.lock`."""
    outputs = job.outputs.declared()

    def save(publishes: Mapping[str, PublishRecord]) -> None:
        snapshot.save_record(record.model_copy(update={"publishes": dict(publishes)}))

    resolved = writes if writes is not None else snapshot.writes()
    publishes = publish.publish(_publication(job, record, runtime, again=again), outputs, resolved, runtime.destination, save=save, existing=existing)
    final = _published(record, publishes, outputs, runtime.clock())
    snapshot.save_record(final)
    return final


def _publication(job: Job, record: RunRecord, runtime: Runtime, *, again: bool) -> publish.Publication:
    environment = runtime.environment
    naming = (lambda name: ledger_name(environment, name, publish.ledger.LEDGER)) if environment is not None else (lambda _name: publish.ledger.LEDGER)
    return publish.Publication(record.run_id, job.name, record.parsed_interval(), VERSION, runtime.clock, again=again, ledger_name=naming)


def _published(record: RunRecord, publishes: Mapping[str, PublishRecord], outputs: Mapping[str, Output], at: datetime) -> RunRecord:
    expected = publish.keys(outputs)
    done = [key for key in expected if key in publishes and publishes[key].status in {"committed", "skipped"}]
    wrote = any(entry.status in {"committed", "partial"} for entry in publishes.values())
    status: Status
    if len(done) == len(expected):
        status, code = "published", ExitCode.OK
    elif wrote:
        status, code = "partial", ExitCode.PARTIAL_PUBLISH
    else:
        failed = next((entry for entry in publishes.values() if entry.status == "failed"), None)
        status, code = "failed", failed.exit_code if failed is not None and failed.exit_code is not None else ExitCode.ERROR
    error = next((f"{key}: {entry.error}" for key, entry in publishes.items() if entry.error is not None), None)
    return record.model_copy(update={"status": status, "publishes": dict(publishes), "exit_code": code, "failure_kind": _kind(code), "error": error, "finished_at": at})


@contextmanager
def _one_moment(loader: Loader, datasets: Mapping[str, Dataset], layers: Sequence[Layer]) -> Generator[Loader]:
    """A loader whose every source the run reads is in one read-only transaction, so each database's queries see one
    moment (a file or HTTP source's transaction is no transaction). Sources only a layer answers are not opened."""
    answered = answering([*layers, *loader.layers], datasets)
    sources = dict.fromkeys(loader.resolve(dataset)[1].source for name, dataset in datasets.items() if name not in answered)
    with ExitStack() as stack:
        for source in sources:
            if source != environments.FILE:
                loader = stack.enter_context(loader.read_only(source))
        yield loader


def _template_fields(value: object) -> set[str]:
    if isinstance(value, str):
        try:
            return {name.split(".", 1)[0].split("[", 1)[0] for _, name, _, _ in string.Formatter().parse(value) if name is not None and name}
        except ValueError:
            return set()
    if isinstance(value, Mapping):
        found: set[str] = set()
        for item in value.values():
            found.update(_template_fields(item))
        return found
    if isinstance(value, list | tuple):
        found = set()
        for item in value:
            found.update(_template_fields(item))
        return found
    return set()


def _provider_scope_binds(provider: Provider, directory: Path) -> set[str]:
    query = provider.query
    if isinstance(query, Path):
        return sql_binds(query.read_text(encoding="utf-8")) if query.exists() else set()
    if isinstance(query, Http):
        return _template_fields(query.path) | _template_fields(query.params) | _template_fields(query.body)
    if isinstance(query, str):
        cleaned = query.strip()
        if cleaned.lower().endswith(".sql"):
            path = Path(cleaned)
            resolved = path if path.is_absolute() else directory / path
            return sql_binds(resolved.read_text(encoding="utf-8")) if resolved.exists() else set()
        return sql_binds(query) | _template_fields(query)
    return set()


def scope_problems(job: Job, interval: Interval | None) -> list[str]:
    """Each input or output that names scope binds (`as_of_date`, `interval_start`, `interval_end`) not given by `interval`."""
    if interval is not None and interval.as_of_date is not None:
        return []
    available = set(interval.binds()) if interval is not None else set()
    missing_scope = set(SCOPE_BINDS) - available
    problems: list[str] = []
    for name, dataset in job.inputs.declared().items():
        used: set[str] = set()
        for provider in dataset.all_providers().values():
            used.update(_provider_scope_binds(provider, job.directory))
        for fill in dataset.fills.values():
            if isinstance(fill, Compute):
                used.update(item.name for item in fill.inputs if isinstance(item, ScopeBind))
        if missing := sorted(used & missing_scope):
            problems.append(_scope_reason(name, missing, interval))
    for name, output in job.outputs.declared().items():
        if isinstance(output, FileSink | HttpSink) and (missing := sorted(_template_fields(output.target) & missing_scope)):
            problems.append(_scope_reason(name, missing, interval))
    return problems


def _scope_reason(name: str, missing: Sequence[str], interval: Interval | None) -> str:
    if list(missing) == [AS_OF_DATE]:
        span = f"the interval {interval}" if interval is not None else "no interval"
        return f"{name} names {AS_OF_DATE}, and this run has {span}: run it for one day, with --as-of DATE"
    return f"{name} names {', '.join(missing)}, and this run has no interval: give --as-of DATE or --interval START..END"


def _kind_mismatches(outputs: Mapping[str, Output], environment: environments.Environment | None) -> list[str]:
    if environment is None:
        return []
    reasons: list[str] = []
    for name, output in outputs.items():
        definition = environment.destinations.get(output.destination) or environment.sources.get(output.destination)
        if definition is None:
            continue
        kind = definition.get("kind")
        if not isinstance(kind, str) or kind == "noop" or ":" in kind:
            continue
        expected = _EXPECTED_KINDS[output.kind]
        if kind not in expected:
            allowed = ", ".join(sorted(expected))
            reasons.append(f"config: {name} ({type(output).__name__}) writes to destination {output.destination!r} of kind {kind!r}, expected {allowed}")
    return reasons


def check_destinations(outputs: Mapping[str, Output], runtime: Runtime, *, publishing: bool) -> list[str]:
    """Every reason the destinations cannot take their rows, before anything loads: first every reason one cannot open
    here, found without opening any (`config:` reasons), then kind mismatches, then each table and ledger against its
    row. A run that does not publish checks the tables it can open and skips the rest."""
    destinations = list(dict.fromkeys(output.destination for output in outputs.values()))
    unopenable = {destination: runtime.unopenable(destination) for destination in destinations}
    if publishing and (found := [f"config: {reason}" for reasons in unopenable.values() for reason in reasons]):
        return found
    if mismatches := _kind_mismatches(outputs, runtime.environment):
        return mismatches
    reasons: list[str] = []
    tables = {name: output for name, output in outputs.items() if isinstance(output, TableOutput)}
    for destination in destinations:
        if unopenable[destination]:
            log.info("not checking destination %s: %s", destination, "; ".join(unopenable[destination]))
            continue
        chosen = {name: output for name, output in tables.items() if output.destination == destination}
        if not chosen:
            continue
        try:
            reasons += _check_tables(runtime, destination, chosen)
        except Exception:
            if publishing:
                raise
            log.warning("could not check destination %s; this run does not publish, so it goes on", destination, exc_info=True)
    return reasons


def _check_tables(runtime: Runtime, destination: str, tables: Mapping[str, TableOutput]) -> list[str]:
    from fi_core.files import ParquetDestination, ParquetWriter  # noqa: PLC0415 -- one destination kind among several

    reasons: list[str] = []
    with runtime.destination(destination) as opened:
        if isinstance(opened, environments.NoopDestination):
            return []
        if not hasattr(opened, "writing"):
            return [f"config: destination {destination} is a {type(opened).__name__}, which holds no tables: a Table writes to mssql, oracle or parquet-table"]
        ledger_table = ledger_name(runtime.environment, destination, publish.ledger.LEDGER) if runtime.environment is not None else publish.ledger.LEDGER
        if isinstance(opened, ParquetDestination):
            if not opened.folder.exists():
                return []
            # Read-only describe without taking write locks or creating .locks/ during a dry run.
            return _describe_writer(ParquetWriter(opened.folder), destination, ledger_table, tables, missing_ok=True)
        with opened.writing() as writer:  # ty: ignore[not-callable] -- it has `writing`, so it is a Destination
            reasons = _describe_writer(writer, destination, ledger_table, tables, missing_ok=False)
    return reasons


def _describe_writer(writer: Writer, destination: str, ledger_table: str, tables: Mapping[str, TableOutput], *, missing_ok: bool) -> list[str]:
    reasons: list[str] = []
    try:
        publish.check_ledger(writer.table(ledger_table, publish.ledger.LedgerRow, publish.ledger.KEY), destination, ledger_table, missing_ok=missing_ok)
    except publish.PublishRefusedError as error:
        reasons.append(f"ledger: {error}")
    for name, output in tables.items():
        try:
            publish.check_destination(output, writer.table(output.table, output.row, output.key), None, missing_ok=missing_ok)
        except publish.PublishRefusedError as error:
            reasons.append(f"{name}: {error}")
    return reasons


def _transform(job: Job, inputs: Inputs, params: Params | None, interval: Interval | None) -> tuple[dict[str, Planned], list[str], str | None, int]:
    """Each output's writes, every reason not to make them, any unexpected crash error, and the exit code."""
    try:
        with timed(log, "transformed"):
            outputs = job.run_transform(inputs, params)
    except RunError as error:
        code = ExitCode.of(error)
        if code == ExitCode.ERROR:
            log.exception("the transform raised")
            return {}, [], f"the transform raised {_headline(error)}{_at(error, job.directory)}", code
        label = code.outcome.replace("_", " ")
        return {}, [f"{label}: {error}"], None, code
    except Exception as error:
        log.exception("the transform raised")
        return {}, [], f"the transform raised {_headline(error)}{_at(error, job.directory)}", ExitCode.ERROR
    planned = changes.plan(outputs, interval)
    reasons = [reason for entry in planned.values() for reason in entry.reasons]
    error_text: str | None = None
    code: int = ExitCode.INVALID_DATA if reasons else ExitCode.OK
    if job.check is not None:
        reasons, error_text, code = _run_check(job, inputs, params, planned, reasons=reasons, code=code)
    for reason in reasons:
        log.warning("not writing: %s", reason)
    return planned, reasons, error_text, code


def _run_check(  # noqa: PLR0913 -- job, inputs, params, planned writes, and prior check state
    job: Job, inputs: Inputs, params: Params | None, planned: Mapping[str, Planned], *, reasons: list[str], code: int
) -> tuple[list[str], str | None, int]:
    conformed = changes.conformed_outputs(job.outputs, planned)
    if conformed is None:
        log.warning("not running the job's check: an output does not conform to its row")
        return reasons, None, code
    try:
        found = job.run_check(inputs, conformed, params)
    except RunError as error:
        check_code = ExitCode.of(error)
        if check_code == ExitCode.ERROR:
            log.exception("the job's check raised")
            return reasons, f"the job's check raised {_headline(error)}{_at(error, job.directory)}", ExitCode.ERROR
        label = check_code.outcome.replace("_", " ")
        reasons = [*reasons, f"check: {error}" if check_code == ExitCode.INVALID_DATA else f"check: {label}: {error}"]
        return reasons, None, check_code if code == ExitCode.OK else code
    except Exception as error:
        log.exception("the job's check raised")
        return reasons, f"the job's check raised {_headline(error)}{_at(error, job.directory)}", ExitCode.ERROR
    else:
        reasons = [*reasons, *(f"check: {reason}" for reason in found)]
        return reasons, None, ExitCode.INVALID_DATA if reasons else code


def _output_record(entry: Planned) -> snapshots.OutputRecord:
    output = entry.output
    rerun_safe = entry.writes.rerun_safe if entry.writes is not None and not isinstance(output, HttpSink) else output.rerun_safe
    return snapshots.output_record(output.kind, output.destination, output.target, output.write_label, entry.writes, rerun_safe=rerun_safe)


def keeps_frames(mode: SnapshotMode, record: RunRecord) -> bool:
    """Whether a snapshot keeps its Parquet frames: never for a run not ready, which a scheduler polls; otherwise as
    its mode says, `on_failure` keeping them for a run that did not succeed."""
    if record.exit_code == ExitCode.NOT_READY:
        return False
    match mode:
        case "full":
            return True
        case "on_failure":
            return record.status not in {"checked", "published"}
        case "metadata_only":
            return False


def _finish(  # noqa: PLR0913, PLR0917 -- the record, and what its snapshot keeps
    record: RunRecord,
    runtime: Runtime,
    params_text: str | None,
    inputs: Mapping[str, pa.Table],
    planned: Mapping[str, Planned],
    mode: SnapshotMode,
    *,
    frames: Mapping[str, pd.DataFrame] | None = None,
    shadow: Mapping[str, ShadowReport] | None = None,
    input_keys: Mapping[str, Sequence[str]] | None = None,
    output_keys: Mapping[str, Sequence[str]] | None = None,
) -> Result:
    keep = keeps_frames(mode, record)
    record = record.model_copy(update={"frames_saved": keep and bool(inputs or planned)})
    writes = {name: entry.writes for name, entry in planned.items() if entry.writes is not None}
    snapshot = None
    if runtime.snapshot_root is not None:
        snapshot = snapshots.write(runtime.snapshot_root, record, params_text, inputs if keep else {}, writes if keep else {}, shadow=shadow, input_keys=input_keys, output_keys=output_keys)
        log.info("saved the snapshot", extra={"snapshot": snapshot.root.location, "frames_saved": record.frames_saved})
    return Result(record, snapshot, dict(frames or {}), dict(planned))


def record_summary(record: RunRecord) -> str:
    """One-line summary shared by termination status, alerts, and CLI output."""
    return record.error or ("; ".join(record.reasons[:3]) if record.reasons else f"{record.job} {record.status}")


def recover_cmd(record: RunRecord) -> str | None:
    """The recovery command for a run `job resume` can finish, else None."""
    return f"job resume {record.run_id}" if resumable(record) else None


def _done(tracker: Tracker, record: RunRecord) -> None:
    code = record.exit_code if record.exit_code is not None else ExitCode.ERROR
    tracker.recover_cmd = recover_cmd(record)  # set here: `done` cannot clear it
    side_effects: SideEffects | None = "committed" if record.status == "published" else "partial" if record.status == "partial" else None
    tracker.done(ExitCode(code), side_effects=side_effects, summary=record_summary(record))


def _summary(record: RunRecord) -> None:
    """The run's one summary record: what a dashboard or a monitor reads."""
    seconds = (record.finished_at - record.started_at).total_seconds() if record.finished_at is not None else None
    log.info(
        "run summary",
        extra={
            "status": record.status, "exit_code": record.exit_code, "failure_kind": record.failure_kind, "interval": record.interval,
            "environment": record.environment, "inputs": {name: entry.rows for name, entry in record.inputs.items()},
            "outputs": {name: entry.rows for name, entry in record.outputs.items()}, "reasons": len(record.reasons), "error": record.error,
            "publishes": {name: entry.status for name, entry in record.publishes.items()}, "seconds": round(seconds, 3) if seconds is not None else None,
        },
    )  # fmt: skip


def _kind(code: int | None) -> str | None:
    if code is None or code == ExitCode.OK:
        return None
    return ExitCode(code).outcome


def _headline(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"


def _at(error: BaseException, directory: Path) -> str:
    """Where in the job's code an error surfaced, as `, at jobs/positions/job.py:14 in transform`."""
    ours = [entry for entry in traceback.extract_tb(error.__traceback__) if Path(entry.filename).resolve().is_relative_to(directory)]
    if not ours:
        return ""
    last = ours[-1]
    return f", at {Path(last.filename).resolve().relative_to(repo_root(directory))}:{last.lineno} in {last.name}"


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
    replaying = replace(
        request,
        interval=original.parsed_interval(),
        params=params,
        params_source=request.params_source or f"run:{original.run_id}",
        from_run=source,
        replay_of=original.run_id,
        publish=False,
        labels={**request.labels, "replay_of": original.run_id},
        status_path=Path(os.devnull),  # a replay is not a run of the job, so it leaves the job's termination status alone
    )
    result = run(job, replaying, Runtime(None, snapshot_root, clock=clock, open_loader=layers_only))
    after = {name: entry.writes for name, entry in result.planned.items() if entry.writes is not None}
    diffs = compare_writes(job, source.writes(), after, atol=atol, rtol=rtol) if result.ok else {}
    return Replayed(result, original, diffs)


@contextmanager
def layers_only() -> Generator[Loader]:
    """A loader that reads files and nothing else: what a replay and a fixture run load through, so a dataset no
    layer answers fails rather than reaching a database."""
    yield Loader({FILE: FileSource()}, missing=lambda name, reader: f"{reader} reads from {name}, and this run reads only files: give its folder a file for it")


def _removal_frame(removal: Removal | None) -> pd.DataFrame:
    columns = ("scope", "column", "start", "end")
    if removal is None:
        return pd.DataFrame({col: pd.Series([], dtype="str") for col in columns})
    has_within = removal.within is not None
    has_matching = removal.matching is not None
    scope = "range+matching" if has_within and has_matching else "range" if has_within else "matching" if has_matching else "all"
    row = {
        "scope": scope,
        "column": removal.within.column if removal.within is not None else None,
        "start": removal.within.start.isoformat() if removal.within is not None else None,
        "end": removal.within.end.isoformat() if removal.within is not None else None,
    }
    return pd.DataFrame({col: pd.Series([row[col]], dtype="str") for col in columns})


_NUMPY_NULLABLE: dict[str, tuple[object, str]] = {"b": (pd.NA, "boolean"), "i": (pd.NA, "Int64"), "u": (pd.NA, "UInt64"), "f": (np.nan, "float64")}


def _null_series(length: int, sample: pd.Series) -> pd.Series:
    dtype = sample.dtype
    if isinstance(dtype, pd.ArrowDtype):
        return pd.Series(pd.arrays.ArrowExtensionArray(pa.nulls(length, dtype.pyarrow_dtype)))
    if isinstance(dtype, pd.CategoricalDtype) or pd.api.types.is_string_dtype(dtype):
        return pd.Series([None] * length, dtype="str")
    if isinstance(dtype, np.dtype):
        missing, target = _NUMPY_NULLABLE.get(dtype.kind, (pd.NaT, dtype))
        return pd.Series([missing] * length, dtype=target)
    return pd.Series([pd.NA] * length, dtype=dtype)


_MAX_DECIMAL128_PRECISION = 38


def _check_tolerance(value: float, name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value) or value < 0:
        msg = f"{name} must be finite and >= 0, got {value!r}"
        raise ValueError(msg)


def _dtype_group(dtype: object) -> str:
    checks: tuple[tuple[bool, str], ...] = (
        (isinstance(dtype, pd.ArrowDtype) and bool(pa.types.is_decimal(dtype.pyarrow_dtype)), "decimal"),
        (isinstance(dtype, pd.CategoricalDtype) or pd.api.types.is_string_dtype(dtype), "string"),  # ty: ignore[invalid-argument-type] -- pandas dtype union
        (pd.api.types.is_bool_dtype(dtype), "bool"),  # ty: ignore[invalid-argument-type] -- pandas dtype union
        (pd.api.types.is_integer_dtype(dtype), "int"),  # ty: ignore[invalid-argument-type] -- pandas dtype union
        (pd.api.types.is_float_dtype(dtype), "float"),  # ty: ignore[invalid-argument-type] -- pandas dtype union
        (isinstance(dtype, pd.DatetimeTZDtype), f"datetime_tz:{dtype.tz}" if isinstance(dtype, pd.DatetimeTZDtype) else ""),
        (pd.api.types.is_datetime64_any_dtype(dtype), "datetime"),  # ty: ignore[invalid-argument-type] -- pandas dtype union
    )
    for matched, group in checks:
        if matched:
            return group
    return str(dtype)


def _as_text_series(series: pd.Series) -> pd.Series:
    return pd.Series([None if pd.isna(value) else str(value) for value in series.tolist()], index=series.index, dtype="str")


def _common_dtype(left: object, right: object, group: str) -> pd.ArrowDtype | pd.DatetimeTZDtype | np.dtype | None:
    if group == "decimal" and isinstance(left, pd.ArrowDtype) and isinstance(right, pd.ArrowDtype):
        lp, rp = left.pyarrow_dtype, right.pyarrow_dtype
        scale = max(lp.scale, rp.scale)
        precision = max(lp.precision - lp.scale, rp.precision - rp.scale) + scale
        return pd.ArrowDtype(pa.decimal128(precision, scale)) if precision <= _MAX_DECIMAL128_PRECISION else None
    if group == "datetime":
        return np.dtype("datetime64[us]")
    if group.startswith("datetime_tz:") and isinstance(left, pd.DatetimeTZDtype):
        return pd.DatetimeTZDtype(unit="us", tz=left.tz)
    return None


def _align_column(left: pd.Series, right: pd.Series) -> tuple[pd.Series, pd.Series]:
    if left.dtype == right.dtype:
        return left, right
    left_group, right_group = _dtype_group(left.dtype), _dtype_group(right.dtype)
    if left_group == right_group:
        if left_group in {"int", "float", "bool", "string"}:
            return left, right
        common = _common_dtype(left.dtype, right.dtype, left_group)
        if common is not None:
            return left.astype(common), right.astype(common)
    return _as_text_series(left), _as_text_series(right)


def _align_frames(left: pd.DataFrame, right: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, bool]:
    left_cols = [str(col) for col in left.columns]
    right_cols = [str(col) for col in right.columns]
    schema_changed = set(left_cols) != set(right_cols)
    all_cols = list(dict.fromkeys([*left_cols, *right_cols]))
    left_data: dict[str, pd.Series] = {}
    right_data: dict[str, pd.Series] = {}
    for col in all_cols:
        l_series = left[col] if col in left.columns else _null_series(len(left), right[col])
        r_series = right[col] if col in right.columns else _null_series(len(right), left[col])
        left_data[col], right_data[col] = _align_column(l_series, r_series)
    return pd.DataFrame(left_data, index=left.index), pd.DataFrame(right_data, index=right.index), schema_changed


def _schema_diff(left_cols: list[str], right_cols: list[str], before_rows: int, after_rows: int) -> FrameDiff:
    rows = {
        "key": pd.Series(["<schema>"], dtype="str"),
        "kind": pd.Series(["changed"], dtype="str"),
        "column": pd.Series(["<schema>"], dtype="str"),
        "before": pd.Series([json.dumps(left_cols)], dtype="str"),
        "after": pd.Series([json.dumps(right_cols)], dtype="str"),
    }
    return FrameDiff(before_rows, after_rows, 0, 0, 0, 1, {"<schema>": 1}, pd.DataFrame(rows, columns=pd.Index(DIFF_COLUMNS)))


def compare_writes(job: Job | None, before: Mapping[str, Writes], after: Mapping[str, Writes], *, atol: float = 0.0, rtol: float = 0.0) -> dict[str, dict[str, FrameDiff]]:
    """How two runs' writes differ, by output and operation, matched by each output's key."""
    _check_tolerance(atol, "atol")
    _check_tolerance(rtol, "rtol")
    outputs = job.outputs.declared() if job is not None else {}
    found: dict[str, dict[str, FrameDiff]] = {}
    for name in dict.fromkeys([*before, *after]):
        key = outputs[name].key if name in outputs else ()
        old_writes = before.get(name)
        new_writes = after.get(name)
        delete_diff = diff_frames(_removal_frame(old_writes.delete if old_writes else None), _removal_frame(new_writes.delete if new_writes else None), key=())
        if not delete_diff.same:
            found.setdefault(name, {})["delete"] = delete_diff
        old = old_writes.tables() if old_writes is not None else {}
        new = new_writes.tables() if new_writes is not None else {}
        for operation in dict.fromkeys([*old, *new]):
            raw_left = frame(old[operation]) if operation in old else _empty_like(new[operation])
            raw_right = frame(new[operation]) if operation in new else _empty_like(old[operation])
            left_cols = [str(col) for col in raw_left.columns]
            right_cols = [str(col) for col in raw_right.columns]
            left, right, schema_changed = _align_frames(raw_left, raw_right)
            if operation == "delete_matching":
                effective_key: tuple[str, ...] = ()
            else:
                usable = tuple(column for column in key if column in raw_left.columns and column in raw_right.columns)
                effective_key = usable if len(usable) == len(key) else ()
            if len(raw_left) == 0 and len(raw_right) == 0:
                difference = FrameDiff(0, 0, 0, 0, 0, 0)
            else:
                if (atol or rtol) and not effective_key and operation != "delete_matching":
                    log.warning("comparing %s %s without a key: atol/rtol require a key, using exact multiset comparison", name, operation)
                difference = diff_frames(left, right, key=effective_key, atol=atol if effective_key else 0.0, rtol=rtol if effective_key else 0.0)
            if difference.same and schema_changed:
                difference = _schema_diff(left_cols, right_cols, len(raw_left), len(raw_right))
            if not difference.same:
                found.setdefault(name, {})[operation] = difference
    return found


def _empty_like(table: pa.Table) -> pd.DataFrame:
    return frame(table.schema.empty_table())


def resume(job: Job, source: Snapshot, runtime: Runtime, *, force: bool = False, again: bool = False, status_path: Path | None = None) -> RunRecord:  # noqa: PLR0913 -- resume options are keyword-only
    """Finish publishing a run that failed partway, from its snapshot: the destinations that committed are not written
    again. A sink that began and did not finish, and is not safe to send again, is refused unless `force`."""
    record = source.record()
    bind(run_id=record.run_id, job=job.name)
    interval = record.parsed_interval()
    tracker = Tracker(FRAMEWORK, job.name, partition=interval.partition if interval else None, run_id=record.run_id, path=status_path)
    tracker.start()
    try:
        with held(source.root / PUBLISH_LOCK):
            final = _resume(job, source, runtime, force=force, again=again, tracker=tracker)
    except BaseException as error:  # a stopped resume is recorded too, and its lock released
        tracker.done(ExitCode.of(error), summary=_headline(error))
        raise
    _summary(final)
    _done(tracker, final)
    return final


def resumable(record: RunRecord) -> bool:
    """Whether `job resume` can finish this run's publish: every check passed, publishing began and did not finish,
    and the snapshot kept the writes. A publish that failed on invalid data, as a refused `Append()`, fails the same
    way again, so a run that ends there does not resume."""
    began = record.status in {"partial", "publishing"} or (record.status == "failed" and bool(record.publishes) and record.exit_code != ExitCode.INVALID_DATA)
    return began and not record.reasons and record.frames_saved


def _check_saved_writes(name: str, output: Output, writes: Writes) -> None:
    """Check the actual saved operation schemas before a resume opens any destination."""
    if not isinstance(output, TableOutput):
        return
    for table in (writes.upsert, writes.insert_new):
        if table is not None and schema_key(table.schema) != output.key:
            msg = f"{name} changed or lacks its saved key: resume with the code the run ran"
            raise JobError(msg)
    if isinstance(output.write, ReplaceWhere):
        removal = writes.delete
        column = removal.within.column if removal and removal.within else None
        matching = tuple(removal.matching.column_names) if removal and removal.matching is not None else ()
        if removal is None or (column, matching) != (output.write.interval, output.write.matching):
            msg = f"{name} changed its replacement scope: resume with the code the run ran"
            raise JobError(msg)


def _resume(job: Job, source: Snapshot, runtime: Runtime, *, force: bool, again: bool, tracker: Tracker) -> RunRecord:  # noqa: PLR0913 -- resume options and tracker
    record = source.record()  # read under the lock: another process may have published since
    if record.status == "published":
        log.info("already published")
        return record
    if not resumable(record):
        kept = "" if record.frames_saved else ", and saved no Parquet frames"
        msg = f"run {record.run_id} is {record.status}{kept}: only a run that passed its checks, began publishing and kept its frames resumes; run it again instead"
        raise JobError(msg)
    outputs = job.outputs.declared()
    if set(outputs) != set(record.outputs):
        added = sorted(set(outputs) - set(record.outputs))
        removed = sorted(set(record.outputs) - set(outputs))
        msg = f"the job's outputs changed since the run (added {added or 'none'}, removed {removed or 'none'}): resume with the code the run ran"
        raise JobError(msg)
    for name, output in record.outputs.items():
        now = outputs[name]
        if (now.kind, now.destination, now.target) != (output.kind, output.destination, output.target):
            msg = f"{name} is written as {(now.kind, now.destination, now.target)} now, and the run wrote {(output.kind, output.destination, output.target)}: resume with the code the run ran"
            raise JobError(msg)
        if now.write_label != output.write:
            msg = f"{name} changed write mode from {output.write!r} to {now.write_label!r}: resume with the code the run ran"
            raise JobError(msg)
    unsafe = [key for key, entry in record.publishes.items() if entry.status == "partial" and ":" in key and not record.outputs[key.partition(":")[2]].rerun_safe]
    if unsafe and not force:
        msg = f"{', '.join(unsafe)} began and did not finish, and sending it again is not safe: what it wrote is unknown. Check it, then resume with --force to send every record again"
        raise JobError(msg)
    writes = source.writes()
    for name, output_now in outputs.items():
        _check_saved_writes(name, output_now, writes[name])
    if record.status == "partial":
        tracker.side_effects = "partial"
    tracker.recover_cmd = f"job resume {record.run_id}"
    tracker.publishing()
    existing = {key: entry for key, entry in record.publishes.items() if entry.status in {"committed", "skipped"}}
    final = _publish(job, record, source, runtime, again=again or record.again, existing=existing, writes=writes)
    if not keeps_frames(record.snapshot_mode, final):
        source.drop_frames()
        final = final.model_copy(update={"frames_saved": False})
        source.save_record(final)
    return final


@dataclass(frozen=True)
class Regression:
    run_id: str
    diffs: dict[str, dict[str, FrameDiff]]
    reasons: list[str]
    error: str | None = None


def regress(job: Job, root: Root, *, last: int, atol: float = 0.0, rtol: float = 0.0, scratch: Root | None = None) -> tuple[list[Regression], int]:  # noqa: PLR0913 -- replay tolerances and options are keyword-only
    """Replay a job's last `last` original published runs that saved their frames, with the code of the day, and how
    each one's writes differ; and how many published runs newer than the oldest replayed were skipped for having no
    frames. Writes nothing but the replays' snapshots in `scratch`."""
    usable: list[Snapshot] = []
    skipped = 0
    for snapshot, record in snapshots.iter_runs(root, job.name):
        if len(usable) == last:
            break
        if record.status != "published" or not record.original:
            continue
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
