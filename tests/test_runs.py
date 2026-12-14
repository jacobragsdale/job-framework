"""The run loop end to end, through a fake SQL source and Parquet destinations: checks, publishing, snapshots, replay
and regress."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pytest
from builders import DAY, PRICES_SQL, FakeSql, Harness, Price, PriceInputs, PriceOutputs, harness, price_job, prices
from fi_core.data.row import schema_key
from fi_core.errors import ExitCode, NotReady
from fi_core.storage import Root

import job_framework as jf
from job_framework import runs, snapshots
from job_framework.changes import Writes


def test_a_checked_run_binds_the_day_saves_its_record_and_publishes_nothing(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path), snapshot_mode=None)
    assert (result.record.status, result.exit_code, result.record.frames_saved) == ("checked", ExitCode.OK, False)
    assert rig.sql.calls == [{"as_of_date": DAY}]
    assert result.snapshot is not None
    assert result.snapshot.record().outputs["daily_prices"].rows == {"insert": 2}
    assert not (tmp_path / "warehouse").exists()
    assert not (result.snapshot.root / "inputs").exists()


def test_a_publish_writes_the_rows_and_a_rerun_of_the_day_replaces_them(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    first = rig.run(job, publish=True)
    assert (first.record.status, first.exit_code) == ("published", ExitCode.OK)
    assert first.record.publishes["warehouse"].counts == {"daily_prices": {"deleted": 0, "upserted": 0, "inserted": 2}}
    assert rig.run(job, publish=True).record.publishes["warehouse"].counts["daily_prices"]["deleted"] == 2
    assert rig.table("daily_prices").num_rows == 2


def test_upsert_replace_and_append_write_as_they_say(tmp_path: Path) -> None:
    class Outputs(jf.Outputs):
        upserted = jf.Table(Price, destination="warehouse", table="upserted", key=("security_id", "price_date"), write=jf.Upsert())
        replaced = jf.Table(Price, destination="warehouse", table="replaced", write=jf.Replace())
        appended = jf.Table(Price, destination="warehouse", table="appended", write=jf.Append())

    job = price_job(tmp_path, Outputs=Outputs)
    rig = harness(tmp_path)
    rig.run(job, publish=True)
    rig.sql.answers = {PRICES_SQL: prices(("XS1", DAY, "102"))}
    rig.run(job, publish=True)
    assert sorted(map(str, rig.table("upserted").column("close").to_pylist())) == ["102.000000", "99.000000"]
    assert rig.table("replaced").num_rows == 1
    assert rig.table("appended").num_rows == 3


def test_steps_group_consecutive_tables_of_a_destination_in_one_transaction(tmp_path: Path) -> None:
    class Outputs(jf.Outputs):
        first = jf.Table(Price, destination="warehouse", table="first", write=jf.Replace())
        second = jf.Table(Price, destination="warehouse", table="second", write=jf.Replace())
        archive = jf.FileSink(Price, destination="files", path="archive/{as_of_date}.csv", write=jf.Replace())
        third = jf.Table(Price, destination="warehouse", table="third", write=jf.Replace())

    result = harness(tmp_path).run(price_job(tmp_path, Outputs=Outputs), publish=True)
    assert list(result.record.publishes) == ["warehouse", "file:archive", "warehouse#2"]
    assert set(result.record.publishes["warehouse"].counts) == {"first", "second"}
    assert (tmp_path / "files" / "archive" / "2026-11-05.csv").read_text(encoding="utf-8").splitlines()[0] == "security_id,price_date,close"


def test_a_file_appends_or_is_replaced(tmp_path: Path) -> None:
    class Outputs(jf.Outputs):
        log = jf.FileSink(Price, destination="files", path="log.parquet", write=jf.Append())
        latest = jf.FileSink(Price, destination="files", path="latest.csv", write=jf.Replace())

    rig, job = harness(tmp_path), price_job(tmp_path, Outputs=Outputs)
    rig.run(job, publish=True)
    rig.run(job, publish=True)
    assert Root.at(tmp_path / "files" / "log.parquet").read_arrow_table().num_rows == 4
    assert len((tmp_path / "files" / "latest.csv").read_text(encoding="utf-8").splitlines()) == 3


def test_a_drifted_table_fails_the_run_before_it_loads(tmp_path: Path) -> None:
    (tmp_path / "warehouse").mkdir()
    Root.at(tmp_path / "warehouse" / "daily_prices.parquet").write_arrow_table(pa.table({"security_id": ["XS1"]}))
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path), publish=True)
    assert (result.record.status, result.exit_code) == ("failed", ExitCode.INVALID_DATA)
    assert "cannot take Price" in result.record.reasons[0]
    assert rig.sql.calls == []


def test_a_destination_that_cannot_open_fails_a_publish_before_it_loads_and_not_a_dry_run(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    rig.broken = {"warehouse"}
    failed = rig.run(price_job(tmp_path), publish=True)
    assert (failed.exit_code, failed.record.reasons) == (ExitCode.ERROR, ["config: warehouse is down"])
    assert rig.sql.calls == []
    assert rig.run(price_job(tmp_path)).record.status == "checked"


def test_a_noop_destination_is_skipped(tmp_path: Path) -> None:
    class Outputs(jf.Outputs):
        prices = jf.Table(Price, destination="noop", table="prices", write=jf.Replace())

    result = harness(tmp_path).run(price_job(tmp_path, Outputs=Outputs), publish=True)
    assert (result.record.status, result.record.publishes["noop"].status) == ("published", "skipped")


def test_a_step_that_fails_after_one_committed_is_a_partial_publish_that_keeps_its_frames(tmp_path: Path) -> None:
    class Outputs(jf.Outputs):
        prices = jf.Table(Price, destination="warehouse", table="prices", write=jf.Replace())
        archive = jf.FileSink(Price, destination="files", path="archive.csv", write=jf.Replace())

    (tmp_path / "files").write_text("a file where a folder should be", encoding="utf-8")
    result = harness(tmp_path).run(price_job(tmp_path, Outputs=Outputs), publish=True, snapshot_mode=None)
    assert (result.record.status, result.exit_code) == ("partial", ExitCode.PARTIAL_PUBLISH)
    assert [entry.status for entry in result.record.publishes.values()] == ["committed", "failed"]
    assert result.snapshot is not None
    saved = result.snapshot.record()
    assert (saved.status, saved.frames_saved) == ("partial", True)
    assert (result.snapshot.root / "inputs" / "prices.parquet").exists()


def test_a_transform_that_raises_exits_1_and_says_where(tmp_path: Path) -> None:
    def transform(inputs: PriceInputs) -> PriceOutputs:
        raise KeyError(inputs.prices.columns[0])

    result = harness(tmp_path).run(price_job(tmp_path, transform=transform))
    assert result.exit_code == ExitCode.ERROR
    assert result.record.error is not None
    assert result.record.error.startswith("the transform raised KeyError: 'security_id'")


def test_a_check_that_fails_exits_5_and_keeps_the_frames_to_replay(tmp_path: Path) -> None:
    def check(inputs: PriceInputs, outputs: PriceOutputs) -> list[str]:
        return [f"{len(outputs.daily_prices)} prices is too few"]

    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path, check=check), publish=True, snapshot_mode=None)
    assert (result.record.status, result.exit_code, result.record.reasons) == ("failed", ExitCode.INVALID_DATA, ["check: 2 prices is too few"])
    assert result.record.frames_saved
    assert not (tmp_path / "warehouse" / "daily_prices.parquet").exists()


def test_the_check_sees_the_outputs_as_conformed(tmp_path: Path) -> None:
    seen: list[object] = []

    def transform(inputs: PriceInputs) -> PriceOutputs:
        return PriceOutputs(daily_prices=inputs.prices.assign(close=inputs.prices["close"].astype(str)))

    def check(inputs: PriceInputs, outputs: PriceOutputs) -> list[str]:
        seen.append(outputs.daily_prices["close"].iloc[0])
        return []

    assert harness(tmp_path).run(price_job(tmp_path, transform=transform, check=check)).ok
    assert seen == [Decimal("101.500000")]


def test_an_input_not_ready_exits_3_and_keeps_no_frames(tmp_path: Path) -> None:
    class Inputs(jf.Inputs):
        prices = jf.Query(Price, source="db", sql=PRICES_SQL, empty="not_ready")

    rig = Harness(tmp_path, FakeSql({PRICES_SQL: prices()}))
    result = rig.run(price_job(tmp_path, Inputs=Inputs))
    assert (result.exit_code, result.record.frames_saved) == (ExitCode.NOT_READY, False)
    assert isinstance(NotReady("x"), jf.RunError)


def test_a_query_that_names_the_day_needs_one(tmp_path: Path) -> None:
    result = harness(tmp_path).run(price_job(tmp_path), as_of_date=None)
    assert (result.exit_code, result.record.reasons) == (ExitCode.ERROR, ["prices names as_of_date, and this run has none: run it for one day, with --as-of DATE"])


class Range(jf.Params):
    start_date: date = date(2026, 11, 1)
    floor: Decimal = Decimal(0)


class RangeInputs(jf.Inputs):
    prices = jf.Query(Price, source="db", sql="SELECT * FROM dbo.prices WHERE price_date >= %(start_date)s", empty="allow", bind_params=("start_date",))


def floored(inputs: RangeInputs, params: Range) -> PriceOutputs:
    return PriceOutputs(daily_prices=inputs.prices.loc[inputs.prices["close"] >= params.floor])


def test_params_are_strict_and_a_bound_param_binds_and_cannot_change_on_replay(tmp_path: Path) -> None:
    sql = "SELECT * FROM dbo.prices WHERE price_date >= %(start_date)s"
    rig = Harness(tmp_path, FakeSql({sql: prices(("XS1", DAY, "101.5"), ("XS2", DAY, "99"))}))
    job = price_job(tmp_path, Params=Range, Inputs=RangeInputs, transform=floored)
    assert rig.run(job, overrides={"floor": "not a number"}).exit_code == ExitCode.ERROR
    assert rig.run(job, params='{"flor": 1}').record.error is not None
    result = rig.run(job, overrides={"floor": "100"})
    assert rig.sql.calls[-1] == {"as_of_date": DAY, "start_date": date(2026, 11, 1)}
    assert result.record.outputs["daily_prices"].rows == {"insert": 1}
    assert result.snapshot is not None
    other = runs.replay(job, result.snapshot, runs.Request(overrides={"floor": "0"}), snapshot_root=rig.snapshots)
    assert other.diffs["daily_prices"]["insert"].added == 1
    with pytest.raises(jf.ContractError, match="changed query-bound params"):
        runs.replay(job, result.snapshot, runs.Request(overrides={"start_date": "2026-10-01"}), snapshot_root=rig.snapshots)


def test_a_replay_rereads_nothing_and_diffs_the_writes(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    original = rig.run(price_job(tmp_path))
    assert original.snapshot is not None
    calls = len(rig.sql.calls)
    same = runs.replay(price_job(tmp_path), original.snapshot, runs.Request(), snapshot_root=rig.snapshots)
    assert same.same
    assert len(rig.sql.calls) == calls
    assert same.result.record.kind == "replay"

    def doubled(inputs: PriceInputs) -> PriceOutputs:
        return PriceOutputs(daily_prices=inputs.prices.assign(close=inputs.prices["close"] * 2))

    changed = runs.replay(price_job(tmp_path, transform=doubled), original.snapshot, runs.Request(), snapshot_root=rig.snapshots)
    assert changed.diffs["daily_prices"]["insert"].changed == 2
    loose = runs.replay(price_job(tmp_path, transform=doubled), original.snapshot, runs.Request(), snapshot_root=rig.snapshots, rtol=1.0)
    assert loose.same


def test_a_run_without_frames_does_not_replay(tmp_path: Path) -> None:
    result = harness(tmp_path).run(price_job(tmp_path), snapshot_mode="off")
    assert result.snapshot is not None
    with pytest.raises(jf.ContractError, match="saved no Parquet frames"):
        runs.replay(price_job(tmp_path), result.snapshot, runs.Request(), snapshot_root=None)


def test_a_run_from_a_saved_run_reads_its_inputs(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    original = rig.run(price_job(tmp_path))
    rig.sql.calls.clear()
    again = rig.run(price_job(tmp_path), from_run=original.snapshot)
    assert (again.ok, rig.sql.calls, again.record.kind) == (True, [], "what-if")


def test_regress_replays_published_original_runs_and_skips_those_without_frames(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    rig.run(job, publish=True, snapshot_mode=None)
    rig.run(job)  # checked, not published: not regressed
    kept = rig.run(job, publish=True)
    found, skipped = runs.regress(job, rig.snapshots, last=5)
    assert ([entry.run_id for entry in found], skipped) == ([kept.record.run_id], 1)
    assert found[0].diffs == {}


def test_latest_and_prev_are_original_runs_and_a_corrupt_record_is_skipped(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    first, second = rig.run(price_job(tmp_path)), rig.run(price_job(tmp_path))
    assert second.snapshot is not None
    runs.replay(price_job(tmp_path), second.snapshot, runs.Request(), snapshot_root=rig.snapshots)
    (tmp_path / "snapshots" / "contoso_job" / "zzz").mkdir()
    (tmp_path / "snapshots" / "contoso_job" / "zzz" / "run.json").write_text("{", encoding="utf-8")
    assert snapshots.find(rig.snapshots, "latest", "contoso_job").run_id == second.record.run_id
    assert snapshots.find(rig.snapshots, "prev").run_id == first.record.run_id
    with pytest.raises(LookupError):
        snapshots.find(rig.snapshots, "no-such-run")


def test_a_snapshot_reads_back_what_it_saved_with_its_keys(tmp_path: Path) -> None:
    result = harness(tmp_path).run(price_job(tmp_path))
    assert result.snapshot is not None
    saved = result.snapshot.writes()["daily_prices"]
    assert saved.insert is not None
    assert saved.insert.equals((result.snapshot.root / "outputs" / "daily_prices" / "insert.parquet").read_arrow_table())
    assert saved.delete is not None
    assert (saved.delete.column, saved.delete.day) == ("price_date", DAY)
    assert schema_key(saved.insert.schema) == ("security_id", "price_date")


def test_a_full_publish_needs_a_snapshot_root(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    runtime = runs.Runtime(None, None, open_loader=rig.loader, open_destination=rig.destination)
    result = runs.run(price_job(tmp_path), runs.Request(as_of_date=DAY, publish=True, snapshot_mode="full"), runtime)
    assert (result.exit_code, result.snapshot) == (ExitCode.ERROR, None)
    assert runs.run(price_job(tmp_path), runs.Request(as_of_date=DAY, publish=True), runtime).record.status == "published"


def test_compare_writes_matches_by_key_and_names_a_change_of_columns(tmp_path: Path) -> None:
    result = harness(tmp_path).run(price_job(tmp_path))
    assert result.snapshot is not None
    before = result.snapshot.writes()
    outputs = PriceOutputs.declared()
    assert runs.compare_writes(outputs, before, before) == {}
    assert runs.compare_writes(outputs, before, {})["daily_prices"]["insert"].removed == 2
    insert = before["daily_prices"].insert
    assert insert is not None
    wider = {"daily_prices": Writes(insert=insert.append_column("extra", pa.array([1, 2])))}
    assert runs.compare_writes(outputs, before, wider)["daily_prices"]["insert"].columns == {"<schema>": 1}


def test_a_transform_that_edits_its_inputs_in_place_leaves_the_snapshot_as_loaded(tmp_path: Path) -> None:
    def transform(inputs: PriceInputs) -> PriceOutputs:
        inputs.prices["close"] = inputs.prices["close"] * 0
        return PriceOutputs(daily_prices=inputs.prices)

    result = harness(tmp_path).run(price_job(tmp_path, transform=transform))
    assert result.snapshot is not None
    saved = (result.snapshot.root / "inputs" / "prices.parquet").read_arrow_table()
    assert pd.Series(saved.column("close").to_pylist()).tolist() == [Decimal("101.500000"), Decimal("99.000000")]
