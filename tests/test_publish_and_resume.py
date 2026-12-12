"""Publishing and resuming: each publish saved before and after it is sent, one process at a time, an honest record
when something fails after the snapshot exists, and a `recover_cmd` only while `job resume` can finish the run."""

import logging
import signal
import socket
import sys
from collections.abc import Callable, Generator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

import httpx
import pyarrow as pa
import pytest
from builders import CLOCK, DAY, META, PRICES_SQL, AppendOutputs, FakeSql, Harness, Price, PriceInputs, PriceOutputs, harness, module, price_job, prices
from fi_core.data import Bind, Source
from fi_core.data.loader import Loader
from fi_core.environments import Environment
from fi_core.errors import ContractError
from fi_core.files import FileSource
from fi_core.status import Status, read_status
from fi_core.storage import Root

import job_framework as jf
from job_framework import cli, ddl, runs, snapshots
from job_framework.contract import Job, JobError
from job_framework.testing import ContractTests, _state


class Killed(BaseException):
    """What a process that dies mid-publish looks like to the code above it: nothing that `except Exception` stops."""


@dataclass(frozen=True)
class Failing:
    """A source whose every fetch raises `error`."""

    error: Exception

    def fetch(self, _query: object, _binds: Mapping[str, Bind], /) -> pa.Table:
        raise self.error

    @contextmanager
    def read_only(self) -> Generator[Failing]:
        yield self


def loading(rig: Harness, sources: Mapping[str, Source], providers: Mapping[str, str | jf.ShadowRoute] | None = None) -> runs.Runtime:
    """`rig`'s runtime, loading from `sources` and files, through `providers`."""
    loader = Loader({**sources, "file": FileSource()}, providers=providers or {})
    return runs.Runtime(None, rig.snapshots, clock=lambda: CLOCK, open_loader=lambda: nullcontext(loader), open_destination=rig.destination)


class Feed(jf.Outputs):
    daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))
    feed = jf.HttpSink(Price, destination="api", path="/v1/prices", idempotent=False, batch_size=1)


class SafeFeed(jf.Outputs):
    feed = jf.HttpSink(Price, destination="api", path="/v1/prices", idempotent=True, batch_size=1)


class History(jf.Outputs):
    history = jf.FileSink(Price, destination="files", path="history.parquet", write=jf.Append())


def writing(folder: Path, outputs: type[jf.Outputs]) -> Job:
    return price_job(folder, Outputs=outputs, transform=lambda inputs: outputs(**dict.fromkeys(outputs.declared(), inputs.prices)))


def status(path: Path) -> Status:
    return read_status(path.read_text(encoding="utf-8"))


def answers(*steps: Callable[[httpx.Request], httpx.Response]) -> Callable[[httpx.Request], httpx.Response]:
    """Each request's answer in turn."""
    pending = list(steps)

    def answer(request: httpx.Request) -> httpx.Response:
        return pending.pop(0)(request)

    return answer


def ok(_request: httpx.Request) -> httpx.Response:
    return httpx.Response(200)


def test_a_publish_in_flight_is_saved_as_partial_before_it_is_sent(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    seen: list[dict[str, str]] = []

    def look(request: httpx.Request) -> httpx.Response:
        [saved] = snapshots.runs_of(rig.snapshots)
        seen.append({key: entry.status for key, entry in saved.record().publishes.items()})
        return ok(request)

    rig.api = look
    result = rig.run(writing(tmp_path, Feed), publish=True)
    assert result.record.status == "published"
    assert seen[0] == {"warehouse": "committed", "http:feed": "partial"}


def test_a_process_that_dies_mid_publish_leaves_a_resume_that_needs_force(tmp_path: Path) -> None:
    rig = harness(tmp_path)

    def die(_request: httpx.Request) -> httpx.Response:
        raise Killed

    rig.api = answers(ok, die)
    job = writing(tmp_path, Feed)
    status_file = tmp_path / "status.json"
    with pytest.raises(Killed):
        rig.run(job, publish=True, status_path=status_file)
    [saved] = snapshots.runs_of(rig.snapshots)
    record = saved.record()
    assert record.status == "publishing"
    assert {key: entry.status for key, entry in record.publishes.items()} == {"warehouse": "committed", "http:feed": "partial"}
    assert status(status_file).recover_cmd == f"job resume {record.run_id}"
    assert status(status_file).side_effects == "unknown"
    rig.api = ok
    with pytest.raises(JobError, match="--force"):
        runs.resume(job, saved, rig.runtime())
    assert len(rig.sent) == 2
    assert runs.resume(job, saved, rig.runtime(), force=True).status == "published"
    assert len(rig.sent) == 4  # every record again, as --force says
    assert rig.table("job_publishes").num_rows == 1  # the warehouse was not written again


def test_an_appended_file_that_began_and_did_not_finish_needs_force(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = writing(tmp_path, History)
    published = rig.run(job, publish=True)
    assert published.snapshot is not None
    crashed = published.record.model_copy(update={"status": "publishing", "publishes": {"file:history": snapshots.PublishRecord(status="partial", at=CLOCK)}})
    published.snapshot.save_record(crashed)
    with pytest.raises(JobError, match=r"file:history began and did not finish.*--force"):
        runs.resume(job, published.snapshot, rig.runtime())


def test_one_process_publishes_a_run_at_a_time(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    rig.api = lambda _request: httpx.Response(422)  # not retried
    job = writing(tmp_path, SafeFeed)
    failed = rig.run(job, publish=True)
    assert failed.snapshot is not None
    lock = failed.snapshot.root / runs.PUBLISH_LOCK
    assert not lock.exists()  # released when the publish ended
    lock.write_bytes(b"host contoso-01, pid 4242, since 2026-11-06T07:00:00+00:00")
    rig.api = ok
    status_file = tmp_path / "status.json"
    with pytest.raises(FileExistsError, match="pid 4242"):
        runs.resume(job, failed.snapshot, rig.runtime(), status_path=status_file)
    assert status(status_file).exit_code == 1
    assert failed.snapshot.record().status == "partial"  # nothing was published past the lock
    lock.delete_file()
    assert runs.resume(job, failed.snapshot, rig.runtime()).status == "published"


def test_a_sink_that_raised_is_partial_and_an_idempotent_one_resumes(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    rig.api = answers(ok, lambda _request: httpx.Response(422))
    job = writing(tmp_path, SafeFeed)
    status_file = tmp_path / "status.json"
    failed = rig.run(job, publish=True, status_path=status_file)
    assert (failed.record.status, failed.exit_code, failed.record.publishes["http:feed"].status) == ("partial", 6, "partial")
    assert status(status_file).recover_cmd == f"job resume {failed.record.run_id}"
    assert failed.snapshot is not None
    rig.api = ok
    assert runs.resume(job, failed.snapshot, rig.runtime()).status == "published"


def test_a_table_destination_that_raised_rolled_back_and_is_failed(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    opened: list[str] = []

    def second_open_fails(name: str) -> AbstractContextManager[object]:
        opened.append(name)
        if len(opened) > 1:  # the first is the check before loading; the second, the publish
            msg = "the warehouse went away"
            raise ConnectionError(msg)
        return rig.destination(name)

    runtime = runs.Runtime(None, rig.snapshots, clock=lambda: CLOCK, open_loader=rig.loader, open_destination=second_open_fails)
    result = runs.run(price_job(tmp_path), runs.Request(interval=jf.Interval.day(DAY), publish=True), runtime)
    assert result.record.publishes["warehouse"].status == "failed"
    assert (result.record.status, result.exit_code) == ("failed", 1)
    assert runs.resumable(result.record)


def test_a_failure_after_publishing_saves_the_record_and_never_a_second_snapshot(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = writing(tmp_path, SafeFeed)
    crashed: list[bool] = []

    def clock() -> datetime:
        """Raises once: when the run, every publish committed, reads the time to sum them up."""
        if sys._getframe(1).f_code.co_name == "_publish" and not crashed:  # noqa: SLF001 -- a fault injected at one call site
            crashed.append(True)
            msg = "the bookkeeping crashed"
            raise RuntimeError(msg)
        return CLOCK

    status_file = tmp_path / "status.json"
    runtime = runs.Runtime(None, rig.snapshots, clock=clock, open_loader=rig.loader, open_destination=rig.destination)
    result = runs.run(job, runs.Request(interval=jf.Interval.day(DAY), publish=True, status_path=status_file), runtime)
    assert (result.record.status, result.exit_code) == ("publishing", 6)
    assert "the bookkeeping crashed" in (result.record.error or "")
    assert result.record.publishes["http:feed"].status == "committed"
    assert result.snapshot is not None
    assert result.snapshot.record() == result.record
    assert [path.name for path in (tmp_path / "snapshots" / job.name).iterdir()] == [result.record.run_id]  # no .RUN.tmp
    assert status(status_file).recover_cmd == f"job resume {result.record.run_id}"
    assert runs.resume(job, result.snapshot, rig.runtime()).status == "published"


def test_a_snapshot_that_cannot_move_into_place_leaves_no_staging_folder(tmp_path: Path) -> None:
    result = harness(tmp_path).run(price_job(tmp_path))
    assert result.snapshot is not None
    with pytest.raises(OSError, match=r"."):
        snapshots.write(Root.at(tmp_path / "snapshots"), result.record, None, {"prices": prices(("XS1", DAY, "1"))}, {})
    assert [path.name for path in (tmp_path / "snapshots" / result.record.job).iterdir()] == [result.record.run_id]


def test_only_a_run_resume_can_finish_names_a_recover_cmd(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    status_file = tmp_path / "status.json"
    rig.run(price_job(tmp_path), publish=True, status_path=status_file)
    assert (status(status_file).outcome, status(status_file).recover_cmd) == ("ok", None)
    rig.run(price_job(tmp_path, check=lambda _inputs, _outputs: ["no"]), publish=True, status_path=status_file)
    assert (status(status_file).exit_code, status(status_file).recover_cmd) == (5, None)  # a replay recovers nothing
    appending = price_job(tmp_path, Outputs=AppendOutputs)
    rig.run(appending, publish=True)
    refused = rig.run(appending, publish=True, status_path=status_file)
    assert (refused.record.status, refused.exit_code, runs.resumable(refused.record)) == ("failed", 5, False)
    assert status(status_file).recover_cmd is None  # a resume would be refused the same way


def test_sigterm_exits_1_as_the_termination_status_says(monkeypatch: pytest.MonkeyPatch) -> None:
    def stopped(_args: object) -> int:
        signal.raise_signal(signal.SIGTERM)
        return 0

    monkeypatch.setitem(cli.HANDLERS, "list", stopped)
    previous = signal.getsignal(signal.SIGTERM)
    try:
        assert cli.main(["list"]) == 1
    finally:
        signal.signal(signal.SIGTERM, previous)


def test_a_stopped_publish_records_exit_1_and_releases_its_lock(tmp_path: Path) -> None:
    rig = harness(tmp_path)

    def stop(_request: httpx.Request) -> httpx.Response:
        raise KeyboardInterrupt

    rig.api = stop
    status_file = tmp_path / "status.json"
    with pytest.raises(KeyboardInterrupt):
        rig.run(writing(tmp_path, SafeFeed), publish=True, status_path=status_file)
    [saved] = snapshots.runs_of(rig.snapshots)
    assert (status(status_file).exit_code, status(status_file).recover_cmd) == (1, f"job resume {saved.run_id}")
    assert not (saved.root / runs.PUBLISH_LOCK).exists()


def test_a_replay_writes_no_termination_status(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    original = rig.run(job)
    assert original.snapshot is not None
    status_file = tmp_path / "status.json"
    monkeypatch.setenv("JOB_STATUS_PATH", str(status_file))
    runs.replay(job, original.snapshot, runs.Request(), snapshot_root=rig.snapshots)
    runs.regress(job, rig.snapshots, last=5)
    assert not status_file.exists()


def test_ddl_quotes_column_names_that_are_keywords() -> None:
    mssql = ddl.create_table("dbo.daily_prices", Price, ("security_id", "price_date"), "mssql")
    assert "[close] DECIMAL(18,6) NOT NULL" in mssql
    assert "PRIMARY KEY ([security_id], [price_date])" in mssql
    assert '"CLOSE" NUMBER(18,6) NOT NULL' in ddl.create_table("daily_prices", Price, (), "oracle")


def test_an_outcome_logs_one_warning_and_a_bug_a_traceback(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    class Waiting(jf.Inputs):
        prices = jf.Query(Price, source="db", sql=PRICES_SQL, empty="not_ready")

    caplog.set_level(logging.WARNING, logger="job_framework")
    waiting = Harness(tmp_path, FakeSql({PRICES_SQL: prices()})).run(price_job(tmp_path, Inputs=Waiting))
    assert waiting.exit_code == 3
    [outcome] = [record for record in caplog.records if record.name == "job_framework.runs"]
    assert (outcome.levelname, outcome.exc_info) == ("WARNING", None)
    caplog.clear()
    rig = harness(tmp_path)
    broken = runs.run(price_job(tmp_path), runs.Request(interval=jf.Interval.day(DAY)), loading(rig, {"db": Failing(RuntimeError("a driver bug"))}))
    assert broken.exit_code != 0
    bug = [record for record in caplog.records if record.name == "job_framework.runs"]
    assert [record.levelname for record in bug] == ["ERROR"]
    assert bug[0].exc_info is not None


def test_latest_prev_and_regress_count_original_runs_alone(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    first = rig.run(job, publish=True)
    second = rig.run(job, publish=True)
    assert second.snapshot is not None
    runs.replay(job, second.snapshot, runs.Request(), snapshot_root=rig.snapshots)
    fixture = tmp_path / "fixture"
    fixture.mkdir()
    (fixture / "prices.csv").write_text("security_id,price_date,close\nXS9,2026-11-05,1\n", encoding="utf-8")
    what_if = rig.run(job, layers=(fixture,), publish=True)
    assert [record.kind for record in (snapshot.record() for snapshot in snapshots.runs_of(rig.snapshots))] == ["what-if", "replay", "run", "run"]
    assert what_if.record.status == "published"
    assert snapshots.find(rig.snapshots, "latest").run_id == second.record.run_id
    assert snapshots.find(rig.snapshots, "prev", job.name).run_id == first.record.run_id
    found, _ = runs.regress(job, rig.snapshots, last=5)
    assert [entry.run_id for entry in found] == [second.record.run_id, first.record.run_id]


def test_regress_counts_only_the_runs_it_considered_as_skipped(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    rig.run(job, publish=True, snapshot_mode="metadata_only")
    newest = rig.run(job, publish=True)
    found, skipped = runs.regress(job, rig.snapshots, last=1)
    assert ([entry.run_id for entry in found], skipped) == ([newest.record.run_id], 0)
    found, skipped = runs.regress(job, rig.snapshots, last=5)
    assert (len(found), skipped) == (1, 1)


class Quoted(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    price_date: date
    close: Annotated[Decimal, jf.Precision(18, 6)]
    side: Literal["bid", "ask"]


def test_the_idempotency_state_sorts_a_literal_column(tmp_path: Path) -> None:
    table = pa.table({"side": pa.array(["bid", "ask"]).dictionary_encode(), "close": [1, 2]})
    Root.at(tmp_path / "quotes.parquet").write_arrow_table(table)
    assert _state(tmp_path)["quotes.parquet"].column("side").to_pylist() == ["ask", "bid"]


class ShadowInputs(jf.Inputs):
    prices = jf.Dataset("", Price, key=("security_id",), providers={"vendor_a": jf.Provider("db", PRICES_SQL), "vendor_b": jf.Provider("db_b", PRICES_SQL)}, empty="allow")


def shadow_runtime(rig: Harness, shadow: Source) -> runs.Runtime:
    return loading(rig, {"db": rig.sql, "db_b": shadow}, providers={"prices": jf.ShadowRoute("vendor_a", "vendor_b")})


def test_a_shadow_that_differs_is_saved_with_the_run(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path, Inputs=ShadowInputs)
    drifted = FakeSql({PRICES_SQL: prices(("XS1", DAY, "101.5"), ("XS2", DAY, "98"))})
    result = runs.run(job, runs.Request(interval=jf.Interval.day(DAY)), shadow_runtime(rig, drifted))
    read = result.record.inputs["prices"]
    assert (read.provider, read.shadow_diffs, read.shadow_error) == ("vendor_a", 1, None)
    assert result.snapshot is not None
    diffs = (result.snapshot.root / "shadow" / "prices.parquet").read_arrow_table()
    assert diffs.column("column").to_pylist() == ["close"]
    assert snapshots.Snapshot(result.snapshot.root).record().inputs["prices"].shadow_diffs == 1


def test_a_shadow_that_fails_is_recorded_and_the_run_goes_on(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    result = runs.run(price_job(tmp_path, Inputs=ShadowInputs), runs.Request(interval=jf.Interval.day(DAY)), shadow_runtime(rig, Failing(ConnectionError("vendor b is down"))))
    assert result.ok
    assert "vendor b is down" in (result.record.inputs["prices"].shadow_error or "")
    assert result.snapshot is not None
    assert not (result.snapshot.root / "shadow").exists()


def test_a_record_reads_its_inputs_as_fi_core_records_them(tmp_path: Path) -> None:
    result = harness(tmp_path).run(price_job(tmp_path, Inputs=PriceInputs))
    assert result.record.inputs["prices"].source == "db"
    assert result.record.inputs["prices"].rows == 2


def test_resume_honors_again_sets_recover_cmd_rejects_drift_and_drops_frames(tmp_path: Path) -> None:
    class AppendingPair(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))
        history = jf.FileSink(Price, destination="files", path="history.parquet", write=jf.Append())

    job = writing(tmp_path, AppendingPair)
    rig = harness(tmp_path)
    assert rig.run(job, publish=True).record.status == "published"

    # Second run with again=True and snapshot_mode="on_failure" fails on files after warehouse commits -> partial, frames kept
    rig.broken.add("files")
    partial = rig.run(job, publish=True, again=True, snapshot_mode="on_failure")
    assert partial.record.status == "partial"
    assert partial.record.again is True
    assert partial.record.frames_saved is True
    assert partial.snapshot is not None
    assert (partial.snapshot.root / "outputs").exists()

    # Drift checks: removed output or changed output kind refused
    class Smaller(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))

    class KindChanged(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))
        history = jf.Table(Price, destination="files", table="history", write=jf.Append())

    with pytest.raises(JobError, match="outputs changed"):
        runs.resume(writing(tmp_path, Smaller), partial.snapshot, rig.runtime())
    with pytest.raises(JobError, match="written as"):
        runs.resume(writing(tmp_path, KindChanged), partial.snapshot, rig.runtime())

    class ModeChanged(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))
        history = jf.FileSink(Price, destination="files", path="history.parquet", write=jf.Replace())

    for force in (False, True):
        with pytest.raises(JobError, match="write mode"):
            runs.resume(writing(tmp_path, ModeChanged), partial.snapshot, rig.runtime(), force=force)

    class MatchingChanged(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date", matching=("security_id",)))
        history = jf.FileSink(Price, destination="files", path="history.parquet", write=jf.Append())

    with pytest.raises(JobError, match="replacement scope"):
        runs.resume(writing(tmp_path, MatchingChanged), partial.snapshot, rig.runtime(), force=True)

    # Without --force, partial non-rerun-safe file:history is refused
    with pytest.raises(JobError, match="--force"):
        runs.resume(job, partial.snapshot, rig.runtime())

    # If resume fails again while files is still broken, status records side_effects="partial" and recover_cmd
    status_file = tmp_path / "resume_status.json"
    still_partial = runs.resume(job, partial.snapshot, rig.runtime(), force=True, status_path=status_file)
    assert still_partial.status == "partial"
    assert (status(status_file).side_effects, status(status_file).recover_cmd) == ("partial", f"job resume {partial.record.run_id}")

    # Recover files: resume remembers record.again=True, finishes append, and drops frames for on_failure mode
    rig.broken.clear()
    finished = runs.resume(job, partial.snapshot, rig.runtime(), force=True, status_path=status_file)
    assert finished.status == "published"
    assert finished.frames_saved is False
    assert not (partial.snapshot.root / "inputs").exists()
    assert not (partial.snapshot.root / "outputs").exists()
    assert Root.at(tmp_path / "files" / "history.parquet").read_arrow_table().num_rows == 4


@dataclass
class FakeTableHandle:
    name: str
    existing: Mapping[str, list[str]]
    applied: list[str]

    def describe(self) -> list[str] | None:
        return self.existing.get(self.name)


@dataclass
class FakeWriter:
    existing: Mapping[str, list[str]]
    applied: list[str] = field(default_factory=list)

    def table(self, name: str, _row: object = None, _key: object = None) -> FakeTableHandle:
        return FakeTableHandle(name, self.existing, self.applied)


@dataclass
class FakeSqlDestination:
    existing: Mapping[str, list[str]]

    @contextmanager
    def writing(self) -> Generator[FakeWriter]:
        yield FakeWriter(self.existing)


def test_preflight_checks_destination_kind_mismatches_and_ledger_table(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    # Table output pointed at a kind="file" destination fails before loading
    bad_table_env = Environment("dev", "environments.toml", destinations={"warehouse": {"kind": "file", "root": str(tmp_path / "wh")}})
    rt = runs.Runtime(bad_table_env, rig.snapshots, open_loader=rig.loader, open_destination=rig.destination)
    res = runs.run(price_job(tmp_path), runs.Request(interval=jf.Interval.day(DAY), publish=True), rt)
    assert (res.exit_code, rig.sql.events) == (1, [])
    assert any("kind" in reason for reason in res.record.reasons)

    # FileSink pointed at a kind="parquet-table" destination fails before loading
    class FileJob(jf.Outputs):
        report = jf.FileSink(Price, destination="files", path="out.csv", write=jf.Replace())

    bad_file_env = Environment("dev", "environments.toml", destinations={"files": {"kind": "parquet-table", "root": str(tmp_path / "files")}})
    rt_file = runs.Runtime(bad_file_env, rig.snapshots, open_loader=rig.loader, open_destination=rig.destination)
    res_file = runs.run(writing(tmp_path, FileJob), runs.Request(interval=jf.Interval.day(DAY), publish=True), rt_file)
    assert (res_file.exit_code, rig.sql.events) == (1, [])
    assert any("kind" in reason for reason in res_file.record.reasons)

    # Non-Parquet destination with missing ledger table fails check_destinations pointing to job ddl --ledger
    fake_dest = FakeSqlDestination(existing={})
    rt_ledger = runs.Runtime(None, rig.snapshots, open_loader=rig.loader, open_destination=lambda _n: nullcontext(fake_dest))
    problems = runs.check_destinations(price_job(tmp_path).outputs.declared(), rt_ledger, publishing=True)
    assert any("job ddl --ledger" in item for item in problems)


def test_publish_checks_overlap_on_all_tables_before_committing_first(tmp_path: Path) -> None:
    class TwoTables(jf.Outputs):
        first = jf.Table(Price, destination="warehouse", table="first_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))
        second = jf.Table(Price, destination="warehouse", table="second_prices", write=jf.Append())

    job = writing(tmp_path, TwoTables)
    rig = harness(tmp_path)
    assert rig.run(job, publish=True).record.status == "published"

    # Change data for second run; second table's Append() refuses overlapping interval -> first table must stay untouched!
    rig.sql = FakeSql({PRICES_SQL: prices(("XS9", DAY, "500"))})
    refused = rig.run(job, publish=True)
    assert refused.exit_code == 5
    assert rig.table("first_prices").column("security_id").to_pylist() == ["XS1", "XS2"]
    assert rig.table("second_prices").num_rows == 2


def test_contract_tests_oracle_binds_xlsx_idempotency_and_audit_no_io(tmp_path: Path) -> None:
    oracle_sql = "-- %(bogus)s\nSELECT 'HH24:MI' AS fmt, security_id, price_date, close FROM prices WHERE price_date = :as_of_date"
    fixture_dir = tmp_path / "tests" / "fixture"
    fixture_dir.mkdir(parents=True)
    (fixture_dir / "fixture.json").write_text('{"as_of_date": "2026-11-05"}\n', encoding="utf-8")
    (fixture_dir / "prices.csv").write_text("security_id,price_date,close\nXS1,2026-11-05,101.5\n", encoding="utf-8")

    class OracleInputs(jf.Inputs):
        prices = jf.Query(Price, source="db", sql=oracle_sql, empty="allow")

    class WorkbookOutputs(jf.Outputs):
        book = jf.FileSink(Price, destination="files", path="prices_{as_of_date}.xlsx", write=jf.Replace())

    ok_mod = module(tmp_path, Meta=META, Inputs=OracleInputs, Outputs=WorkbookOutputs, transform=lambda i: WorkbookOutputs(book=i.prices))

    class OkContract(ContractTests):
        job = ok_mod

    suite = OkContract()
    suite.check_sql()
    suite.check_fixture(tmp_path / "run_ok")
    suite.check_idempotency(tmp_path / "idem_xlsx")

    # Append job idempotency verifies 2nd publish exits 5 and leaves destinations unchanged
    append_mod = module(tmp_path, Meta=META, Inputs=OracleInputs, Outputs=AppendOutputs, transform=lambda i: AppendOutputs(daily_prices=i.prices))

    class AppendContract(ContractTests):
        job = append_mod

    AppendContract().check_idempotency(tmp_path / "idem_append")

    # Bad sink placeholder fails check_sql
    class BadSinkOutputs(jf.Outputs):
        book = jf.FileSink(Price, destination="files", path="prices_{unknown_key}.csv", write=jf.Replace())

    bad_sink_mod = module(tmp_path, Meta=META, Inputs=OracleInputs, Outputs=BadSinkOutputs, transform=lambda i: BadSinkOutputs(book=i.prices))

    class BadSinkContract(ContractTests):
        job = bad_sink_mod

    with pytest.raises(ContractError, match="unknown_key"):
        BadSinkContract().check_sql()

    # audit_no_io blocks socket I/O inside transform during check_fixture
    def sneaky(i: OracleInputs) -> PriceOutputs:
        socket.getaddrinfo("contoso.com", 443)
        return PriceOutputs(daily_prices=i.prices)

    sneaky_mod = module(tmp_path, Meta=META, Inputs=OracleInputs, Outputs=PriceOutputs, transform=sneaky)

    class SneakyContract(ContractTests):
        job = sneaky_mod

    with pytest.raises(ContractError, match="I/O"):
        SneakyContract().check_fixture(tmp_path / "sneaky")


@pytest.mark.parametrize("mode", [jf.Upsert(), jf.InsertNew()])
def test_resume_uses_the_saved_write_key(tmp_path: Path, mode: jf.Upsert | jf.InsertNew) -> None:
    class Original(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id",), write=mode)

    class Changed(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("price_date",), write=mode)

    rig = harness(tmp_path)
    job = writing(tmp_path, Original)
    ran = rig.run(job, publish=True)
    assert ran.snapshot is not None
    ran.snapshot.save_record(ran.record.model_copy(update={"status": "publishing", "publishes": {}}))
    with pytest.raises(JobError, match="saved key"):
        runs.resume(writing(tmp_path, Changed), ran.snapshot, rig.runtime(), force=True)
    assert runs.resume(job, ran.snapshot, rig.runtime()).status == "published"
