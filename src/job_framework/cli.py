"""The `job` command line: `run`, `replay`, `regress`, `show`, `diff` and `list`. Only `job run --publish` writes to a
destination. Exit codes are `fi_core.errors.ExitCode`'s: 0 ok, 1 error, 2 usage, 3 not ready, 4 unavailable,
5 invalid data, 6 partial publish. Logs go to stderr; what a caller reads (`show --json`, `list`) goes to stdout."""

import argparse
import logging
import signal
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from fi_core import logs
from fi_core.data.layers import FolderLayer, first_date
from fi_core.diff import FrameDiff
from fi_core.environments import PROD, Environment, repo_root
from fi_core.errors import ExitCode, RunError
from fi_core.storage import Root
from pydantic import ValidationError

from job_framework import contract, runs, runtime, snapshots
from job_framework.contract import Job, JobError
from job_framework.runtime import Settings
from job_framework.version import VERSION

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Here:
    """Where a command runs: the repo, its environment, its merged environ, settings and snapshot root."""

    repo: Path
    environment: Environment | None
    environ: Mapping[str, str]
    settings: Settings
    root: Root

    def runtime(self) -> runs.Runtime:
        return runs.Runtime(self.environment, self.root, environ=self.environ, load_deadline_s=self.settings.load_deadline_s)


def _here(args: argparse.Namespace, *, default: str | None = None) -> Here:
    repo = repo_root(Path.cwd())
    environ = runtime.load_env(Path.cwd() if args.env_file is not None else repo, env_file=args.env_file, required=args.env_file is not None)
    environment = runtime.read_environment(repo, default=default, environ=environ)
    root = runtime.snapshot_root(repo, environment, explicit=getattr(args, "snapshot_root", None), environ=environ)
    return Here(repo, environment, environ, runtime.read_settings(environ), root)


def _pairs(values: Sequence[str], what: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for value in values:
        key, sep, rest = value.partition("=")
        if not sep or not key.strip():
            msg = f"{what} {value!r} is KEY=VALUE"
            raise argparse.ArgumentTypeError(msg)
        found[key.strip()] = rest
    return found


def _parser() -> argparse.ArgumentParser:
    shared = argparse.ArgumentParser(add_help=False)
    shared.add_argument("--env-file", type=Path, default=None, help="a .env file to load instead of the repo's .env (fails if missing)")
    rooted = argparse.ArgumentParser(add_help=False, parents=[shared])
    rooted.add_argument("--snapshot-root", help="where snapshots are saved and found")
    compared = argparse.ArgumentParser(add_help=False)
    compared.add_argument("--samples", type=int, default=5, help="differences to print for each output")
    compared.add_argument("--atol", type=float, default=0.0, help="the absolute tolerance for numbers")
    compared.add_argument("--rtol", type=float, default=0.0, help="the relative tolerance for numbers")

    parser = argparse.ArgumentParser(prog="job", description="Run, check, replay and publish batch jobs.")
    parser.add_argument("--version", action="version", version=f"job-framework {VERSION}")
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", parents=[rooted], help="run a job, and publish it with --publish")
    run.add_argument("job", help="the job's entry point name, or its module path")
    run.add_argument("--fixture", action="store_true", help="answer the inputs from the job's tests/fixture, in the dev environment")
    run.add_argument("--as-of", type=date.fromisoformat, help="the business day, YYYY-MM-DD")
    run.add_argument("--params", type=Path, help="a params JSON file (default: the job's params/default.json, or its defaults)")
    run.add_argument("--param", action="append", default=[], metavar="KEY=VALUE", help="override one param; repeatable")
    run.add_argument("--data", action="append", type=Path, default=[], help="a folder whose files answer the datasets they name; repeatable")
    run.add_argument("--patches", action="append", type=Path, default=[], help="a folder of patches to apply to the inputs; repeatable")
    run.add_argument("--from-run", metavar="RUN", help="answer every input from a saved run (never in prod)")
    run.add_argument("--label", action="append", default=[], metavar="KEY=VALUE", help="recorded in run.json; repeatable")
    run.add_argument("--publish", action="store_true", help="write the outputs, if every check passes")
    run.add_argument("--snapshot-mode", choices=["full", "on_failure", "off"], help="when to save Parquet frames (default: on_failure)")

    replay = commands.add_parser("replay", parents=[rooted, compared], help="run a saved run's transform again with the code of the day, and diff its writes")
    replay.add_argument("run", help="a run id, latest or prev")
    replay.add_argument("--job", help="the job, where the run id is not enough (latest, prev)")
    replay.add_argument("--params", type=Path, help="other params to replay with")
    replay.add_argument("--param", action="append", default=[], metavar="KEY=VALUE")
    replay.add_argument("--data", action="append", type=Path, default=[])
    replay.add_argument("--patches", action="append", type=Path, default=[])

    regress = commands.add_parser("regress", parents=[rooted, compared], help="replay a job's recent published runs and list what changed")
    regress.add_argument("job")
    regress.add_argument("--last", type=int, default=10)

    show = commands.add_parser("show", parents=[rooted], help="print a run's record")
    show.add_argument("run", help="a run id, latest or prev")
    show.add_argument("--job")
    show.add_argument("--json", action="store_true", dest="as_json")

    compare = commands.add_parser("diff", parents=[rooted, compared], help="how two runs' writes differ")
    compare.add_argument("a")
    compare.add_argument("b")
    compare.add_argument("--job", help="the job, where a run id is not enough (latest, prev)")

    commands.add_parser("list", parents=[shared], help="list the jobs the installed packages list")
    return parser


def _stopped(signum: int, _frame: object) -> None:
    raise KeyboardInterrupt(signal.Signals(signum).name)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    is_main = threading.current_thread() is threading.main_thread()
    previous = signal.signal(signal.SIGTERM, _stopped) if is_main else None
    try:
        logs.setup(env_prefix="JOB_FRAMEWORK_LOG_", packages=["job_framework", "jobs"])
        return HANDLERS[args.command](args)
    except argparse.ArgumentTypeError as error:
        sys.stderr.write(f"job: {error}\n")
        return ExitCode.USAGE
    except (JobError, LookupError, FileExistsError, FileNotFoundError, ValidationError, ValueError) as error:
        log.error("%s", error)  # noqa: TRY400 -- a mistake to correct, not a crash to debug
        return ExitCode.ERROR
    except RunError as error:
        logs.failure(log, "failed", error)
        return error.exit_code
    except KeyboardInterrupt:
        log.warning("stopped")
        return ExitCode.ERROR
    finally:
        if previous is not None:
            signal.signal(signal.SIGTERM, previous)


def _job(reference: str) -> Job:
    job = contract.load(reference)
    if top := job.module.partition(".")[0]:
        logs.include(top)
    return job


def _check_folders(folders: Sequence[Path]) -> None:
    if missing := [str(folder) for folder in folders if not folder.is_dir()]:
        msg = f"folders do not exist: {missing}"
        raise FileNotFoundError(msg)


def _params_source(job: Job, params_file: Path | None, overrides: Mapping[str, str], default: str) -> str | None:
    if job.params is None:
        return None
    base = str(params_file) if params_file is not None else default
    return f"{base} + --param {', '.join(sorted(overrides))}" if overrides else base


def _run(args: argparse.Namespace) -> int:
    job = _job(args.job)
    here = _here(args, default=runtime.DEV if args.fixture else None)
    if here.environment is not None and here.environment.name == PROD and (args.fixture or args.data or args.patches or args.from_run):
        msg = "--fixture, --data, --patches and --from-run override inputs, which a prod run never does"
        raise ValueError(msg)
    folders = [*([job.directory / "tests" / "fixture"] if args.fixture else []), *args.data]
    _check_folders([*folders, *args.patches])
    from_run = snapshots.find(here.root, args.from_run, job.name) if args.from_run is not None else None
    as_of = args.as_of
    if as_of is None and from_run is not None:
        as_of = from_run.record().as_of_date
    if as_of is None:
        as_of = first_date([FolderLayer(Root.at(folder)) for folder in folders])
    overrides = _pairs(args.param, "--param")
    default = str(file) if (file := job.directory / "params" / "default.json").exists() else "defaults"
    request = runs.Request(
        as_of_date=as_of, params=args.params.read_text(encoding="utf-8") if args.params is not None else None, params_source=_params_source(job, args.params, overrides, default),
        overrides=overrides, layers=tuple(folders), patches=tuple(args.patches), from_run=from_run, labels=_pairs(args.label, "--label"), publish=args.publish,
        snapshot_mode=args.snapshot_mode or here.settings.snapshot_mode, git_sha=here.settings.git_sha, image=here.settings.image,
    )  # fmt: skip
    result = runs.run(job, request, here.runtime())
    _print_record(result.record)
    return result.exit_code


def _replay(args: argparse.Namespace) -> int:
    here = _here(args)
    _check_folders([*args.data, *args.patches])
    source = snapshots.find(here.root, args.run, args.job)
    original = source.record()
    job = _job(args.job or original.job)
    overrides = _pairs(args.param, "--param")
    request = runs.Request(
        params=args.params.read_text(encoding="utf-8") if args.params is not None else None, params_source=_params_source(job, args.params, overrides, f"run:{original.run_id}"),
        overrides=overrides, layers=tuple(args.data), patches=tuple(args.patches), git_sha=here.settings.git_sha, image=here.settings.image,
    )  # fmt: skip
    replayed = runs.replay(job, source, request, snapshot_root=here.root, atol=args.atol, rtol=args.rtol)
    record = replayed.result.record
    _say(f"replayed {source.run_id} as {record.run_id}: {record.status}")
    for line in [*(f"  reason: {reason}" for reason in record.reasons), *([f"  error: {record.error}"] if record.error is not None else [])]:
        _say(line)
    _print_diffs(replayed.diffs, args.samples)
    if not replayed.result.ok:
        return replayed.result.exit_code
    return ExitCode.OK if replayed.same else ExitCode.INVALID_DATA


def _regress(args: argparse.Namespace) -> int:
    job = _job(args.job)
    found, skipped = runs.regress(job, _here(args).root, last=args.last, atol=args.atol, rtol=args.rtol)
    errors = [entry for entry in found if entry.error is not None]
    changed = [entry for entry in found if entry.error is None and (entry.diffs or entry.reasons)]
    for entry in found:
        _say(f"{entry.run_id}  {f'error: {entry.error}' if entry.error is not None else 'changed' if entry.diffs or entry.reasons else 'same'}")
        for reason in entry.reasons:
            _say(f"  reason: {reason}")
        _print_diffs(entry.diffs, args.samples, indent="  ")
    _say(f"{len(found)} replayed, {len(changed)} changed, {len(errors)} errors, {skipped} skipped for saving no frames")
    return ExitCode.ERROR if errors else ExitCode.INVALID_DATA if changed else ExitCode.OK


def _show(args: argparse.Namespace) -> int:
    record = snapshots.find(_here(args).root, args.run, args.job).record()
    if args.as_json:
        _say(record.model_dump_json(indent=2))
    else:
        _print_record(record)
    return ExitCode.OK


def _diff(args: argparse.Namespace) -> int:
    root = _here(args).root
    a, b = snapshots.find(root, args.a, args.job), snapshots.find(root, args.b, args.job)
    if unsaved := [record.run_id for record in (a.record(), b.record()) if not record.frames_saved]:
        msg = f"runs {unsaved} saved no Parquet frames (not ready, or kept light by their snapshot mode), so they cannot be diffed"
        raise JobError(msg)
    try:
        outputs = contract.load(args.job or a.record().job).outputs.declared()
    except JobError:
        outputs = {}
    diffs = runs.compare_writes(outputs, a.writes(), b.writes(), atol=args.atol, rtol=args.rtol)
    _print_diffs(diffs, args.samples)
    return ExitCode.OK if not diffs else ExitCode.INVALID_DATA


def _list(_args: argparse.Namespace) -> int:
    for name, module in sorted(contract.listed().items()):
        _say(f"{name}  {module}")
    return ExitCode.OK


def _print_record(record: snapshots.RunRecord) -> None:
    _say(f"{record.job} {record.run_id}: {record.status} (exit {record.exit_code}){f', {record.as_of_date}' if record.as_of_date is not None else ''}")
    details = [f"{label}={value}" for label, value in (("env", record.environment), ("params", record.params_source), ("git_sha", record.git_sha)) if value is not None]
    if details or not record.frames_saved:
        _say("  meta: " + ", ".join([*details, *(["frames_saved=false"] if not record.frames_saved else [])]))
    for name, entry in record.inputs.items():
        _say(f"  input  {name}: {entry.rows} rows from {entry.source or entry.layer}")
    for name, output in record.outputs.items():
        _say(f"  output {name}: {', '.join(f'{operation} {count}' for operation, count in output.rows.items()) or 'no rows'} -> {output.destination}/{output.target}")
    for name, entry in record.publishes.items():
        _say(f"  publish {name}: {entry.status}{f' ({entry.error})' if entry.error is not None else ''}")
    for reason in record.reasons:
        _say(f"  reason: {reason}")
    if record.error is not None:
        _say(f"  error: {record.error}")
    if record.frames_saved:
        _say(f"  replay: job replay {record.run_id}")


def _print_diffs(diffs: dict[str, dict[str, FrameDiff]], samples: int, *, indent: str = "") -> None:
    if not diffs:
        _say(f"{indent}no differences")
    for name, operations in diffs.items():
        for operation, difference in operations.items():
            _say(f"{indent}{name} {operation}: " + difference.summary(sample=samples).replace("\n", f"\n{indent}"))


def _say(text: str) -> None:
    """What a caller reads: stdout, apart from the logs on stderr."""
    sys.stdout.write(text + "\n")


HANDLERS: dict[str, Callable[[argparse.Namespace], int]] = {"run": _run, "replay": _replay, "regress": _regress, "show": _show, "diff": _diff, "list": _list}


if __name__ == "__main__":
    sys.exit(main())
