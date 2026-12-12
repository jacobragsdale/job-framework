"""`job manifest`: the repo's jobs as fi-core's `manifest.json`, which a deploy reads to schedule them, from their
contracts alone: nothing is opened. A job with several `Meta.schedules` is one entry for each, named
`<job>_<schedule>`."""

from collections.abc import Sequence
from pathlib import Path

from fi_core import environments
from fi_core.manifest import JobManifest, Manifest, repo_name, repo_root, scheduled, used_sources, write_manifest
from fi_core.meta import RUN_KIND_LABEL, SCHEDULE_LABEL, Asset, Partitioning, Schedule, produced_assets

from job_framework.contract import Job, JobError
from job_framework.outputs import HttpSink
from job_framework.runs import scope_problems
from job_framework.version import FRAMEWORK, VERSION

SNAPSHOT_ROOT_VAR = "JOB_FRAMEWORK_SNAPSHOT_ROOT"
DEFAULT_PARAMS = "params/default.json"


def build(jobs: Sequence[Job], *, environment: environments.Environment | None = None, image: str | None = None, repo: str | None = None) -> Manifest:
    names = [job.name for job in jobs]
    if repeated := sorted({name for name in names if names.count(name) > 1}):
        msg = f"manifest repeats job names {repeated}"
        raise JobError(msg)
    ordered = sorted(jobs, key=lambda job: job.name)
    name = repo or (repo_name(ordered[0].directory) if ordered else "unknown")
    entries = tuple(entry for job in ordered for entry in _entries(job, environment, image))
    return Manifest(framework=FRAMEWORK, framework_version=VERSION, repo=name, environment=environment.name if environment else None, jobs=entries)


def export(jobs: Sequence[Job], output: Path | None, *, environment: environments.Environment | None = None, image: str | None = None, repo: str | None = None) -> Manifest:
    manifest = build(jobs, environment=environment, image=image, repo=repo)
    if output is not None:
        write_manifest(output, manifest)
    return manifest


def produced(job: Job) -> tuple[Asset, ...]:
    """Every output a job writes (tables, files and HTTP sinks), as assets, then those its Meta names."""
    derived = (output.asset(name) for name, output in job.outputs.declared().items())
    return produced_assets(derived, job.meta)


def retry_safe(job: Job) -> bool:
    """`Meta.retry_safe` where it is set, else whether every output is safe to write again."""
    if job.meta.retry_safe is not None:
        return job.meta.retry_safe
    # An unscoped HTTP request gets a new idempotency key with each fresh run.
    return all(output.rerun_safe and (not isinstance(output, HttpSink) or partitioning(job) != "none") for output in job.outputs.declared().values())


def partitioning(job: Job) -> Partitioning:
    """Daily for a job whose queries or paths name a scope bind (`as_of_date`, `interval_start`, `interval_end`), as
    `scope_problems` finds them, else none. `Meta.partitioning`, where it is set, wins in the manifest."""
    return "daily" if scope_problems(job, None) else "none"


def _entries(job: Job, environment: environments.Environment | None, image: str | None) -> list[JobManifest]:
    sources = used_sources(job.inputs.declared(), environment)
    destinations = sorted({output.destination for output in job.outputs.declared().values()})
    plain = (*environments.SELECTORS, *([SNAPSHOT_ROOT_VAR] if environment is None or environment.snapshot_root is None else []))
    needed = environments.variables(environment, sources=sources, destinations=destinations, alerting=True, plain=plain)
    unscheduled = JobManifest(
        name=job.name,
        framework=FRAMEWORK,
        module=job.module,
        args=_args(job, None),
        image=image,
        partitioning=partitioning(job),
        produces=produced(job),
        retry_safe=retry_safe(job),
        sources=tuple(sources),
        destinations=tuple(destinations),
        required_env_vars=needed.plain,
        required_secrets=needed.secrets,
    )
    return scheduled(unscheduled, job.meta, args=lambda schedule: _args(job, schedule))


def _args(job: Job, schedule: Schedule | None) -> tuple[str, ...]:
    scheduled_name = f"{job.name}_{schedule.name}" if schedule is not None else job.name
    return ("run", job.name, *_params_args(job, schedule), "--label", f"{RUN_KIND_LABEL}=scheduled", "--label", f"{SCHEDULE_LABEL}={scheduled_name}", "--publish")


def _params_args(job: Job, schedule: Schedule | None) -> list[str]:
    """`--params FILE` for a params file that exists. A missing default file means the class's defaults; a missing
    file a schedule names is a mistake."""
    if job.params is None:
        return []
    named = schedule.params if schedule is not None else DEFAULT_PARAMS
    file = job.directory / named
    if not file.exists():
        if named == DEFAULT_PARAMS:
            return []
        msg = f"{job.name}'s schedule {schedule.name if schedule else ''} names {named}, which is not in {job.directory}"
        raise JobError(msg)
    return ["--params", file.resolve().relative_to(_repo(job).resolve()).as_posix()]


def _repo(job: Job) -> Path:
    return repo_root(job.directory)
