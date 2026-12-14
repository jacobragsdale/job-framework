"""`run`, `replay`, `load` and `open_run` from Python, so an IDE runs and debugs a job by running a file:

    import job_framework as jf
    from jobs.positions import job

    if __name__ == "__main__":
        jf.run(job, fixture=True)
        inputs = jf.load(job, fixture=True)  # the job's Inputs, loaded, for a notebook
        snapshot = jf.open_run(job)  # the latest original run's snapshot: its record, params and writes

A run from Python never publishes: only `job run --publish` writes. It reads the repo's `.env` (or `env_file`) without
mutating `os.environ`, reads the environments file as `job run` does, and saves its snapshot where `job run` would.
`params` is a mapping of overrides over the job's defaults, a `Params` instance, or the `Path` of a params JSON file."""

import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from types import ModuleType

from fi_core.data.layers import FolderLayer, first_date
from fi_core.environments import Environment, repo_root
from fi_core.meta import SnapshotMode
from fi_core.storage import Root

from job_framework import contract, runs, runtime, snapshots
from job_framework.contract import Job
from job_framework.inputs import Inputs
from job_framework.params import Params
from job_framework.runtime import Settings
from job_framework.snapshots import Snapshot

type ParamsGiven = Mapping[str, object] | Params | Path | None
"""Overrides over the job's defaults, a `Params` instance, or a params JSON file."""


def _params(params: ParamsGiven) -> tuple[str | None, dict[str, object], str | None]:
    """The params as a request takes them: JSON text, overrides, and where they came from."""
    match params:
        case None:
            return None, {}, None
        case Path():
            return params.read_text(encoding="utf-8"), {}, str(params)
        case Params():
            return params.model_dump_json(), {}, "api"
        case _:
            return None, dict(params), "api"


@dataclass(frozen=True)
class _Here:
    job: Job
    repo: Path
    environment: Environment | None
    environ: Mapping[str, str]
    settings: Settings

    def runtime(self, root: Root | None) -> runs.Runtime:
        return runs.Runtime(self.environment, root, environ=self.environ, load_deadline_s=self.settings.load_deadline_s)

    def root(self, explicit: str | None = None) -> Root:
        return runtime.snapshot_root(self.repo, self.environment, explicit=explicit, environ=self.environ)


def _here(job: ModuleType | str, *, env_file: str | Path | None, fixture: bool = False) -> _Here:
    found = contract.load(job) if isinstance(job, str) else contract.read(job)
    repo = repo_root(found.directory)
    environ = dict(os.environ) if env_file is None else runtime.load_env(repo, env_file=env_file, required=env_file != ".env")
    environment = runtime.read_environment(repo, default=runtime.DEV if fixture else None, environ=environ)
    return _Here(found, repo, environment, environ, runtime.read_settings(environ))


def _request(here: _Here, *, fixture: bool, as_of: date | str | None, params: ParamsGiven, data: Sequence[str | Path], patches: Sequence[str | Path]) -> runs.Request:  # noqa: PLR0913 -- every option is a keyword
    folders = [*([here.job.directory / "tests" / "fixture"] if fixture else []), *(here.job.directory / folder for folder in data)]
    patch_folders = [here.job.directory / folder for folder in patches]
    if missing := [str(folder) for folder in [*folders, *patch_folders] if not folder.is_dir()]:
        msg = f"folders do not exist: {missing}"
        raise FileNotFoundError(msg)
    day = date.fromisoformat(as_of) if isinstance(as_of, str) else as_of
    if day is None:
        day = first_date([FolderLayer(Root.at(folder)) for folder in folders])
    text, overrides, source = _params(params)
    return runs.Request(
        as_of_date=day, params=text, overrides=overrides, params_source=source or ("defaults" if here.job.params is not None else None), layers=tuple(folders),
        patches=tuple(patch_folders), git_sha=here.settings.git_sha, image=here.settings.image,
    )  # fmt: skip


def run(  # noqa: PLR0913 -- every option is a keyword
    job: ModuleType,
    *,
    fixture: bool = False,
    as_of: date | str | None = None,
    params: ParamsGiven = None,
    data: Sequence[str | Path] = (),
    patches: Sequence[str | Path] = (),
    env_file: str | Path | None = ".env",
    snapshot_mode: SnapshotMode | None = None,
) -> runs.Result:
    """Run a job without publishing. `fixture` lays the job's `tests/fixture` over its sources, and takes its
    `as_of_date` where `as_of` is not given. `data` and `patches` are folders, relative to the job's own. `env_file`
    defaults to the repo's `.env` (optional); pass another path to require it, or `None` to skip it."""
    here = _here(job, env_file=env_file, fixture=fixture)
    request = _request(here, fixture=fixture, as_of=as_of, params=params, data=data, patches=patches)
    return runs.run(here.job, replace(request, snapshot_mode=snapshot_mode or here.settings.snapshot_mode), here.runtime(here.root()))


def load(  # noqa: PLR0913 -- every option is a keyword
    job: ModuleType,
    *,
    fixture: bool = False,
    as_of: date | str | None = None,
    params: ParamsGiven = None,
    data: Sequence[str | Path] = (),
    patches: Sequence[str | Path] = (),
    env_file: str | Path | None = ".env",
) -> Inputs:
    """The job's inputs, loaded and conformed as a run loads them: no transform, and no snapshot. For a notebook, or a
    test of the transform on real data."""
    here = _here(job, env_file=env_file, fixture=fixture)
    return runs.load_inputs(here.job, _request(here, fixture=fixture, as_of=as_of, params=params, data=data, patches=patches), here.runtime(None))


def open_run(job: ModuleType | str, run_id: str = "latest", *, snapshot_root: str | None = None, env_file: str | Path | None = ".env") -> Snapshot:
    """A saved run's snapshot, by its id, or `latest` or `prev`: its `record()`, `params_json()` and `writes()`. `job`
    is the job's module, or its name as the repo lists it."""
    here = _here(job, env_file=env_file)
    return snapshots.find(here.root(snapshot_root), run_id, here.job.name)


def replay(  # noqa: PLR0913 -- every option is a keyword
    job: ModuleType, run_id: str = "latest", *, params: ParamsGiven = None, atol: float = 0.0, rtol: float = 0.0, env_file: str | Path | None = ".env"
) -> runs.Replayed:
    """Run a saved run's transform again, with the code of the day, and compare its writes to the run's. `latest` is
    the newest original run, so not a fixture run: give a fixture run's id, as `jf.run(...).record.run_id`."""
    here = _here(job, env_file=env_file)
    root = here.root()
    text, overrides, origin = _params(params)
    request = runs.Request(params=text, overrides=overrides, params_source=origin)
    return runs.replay(here.job, snapshots.find(root, run_id, here.job.name), request, snapshot_root=root, atol=atol, rtol=rtol)
