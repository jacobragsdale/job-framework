"""Declarations: inputs, outputs and their write modes, the contract a job module exports, and the pure checks on what a
transform returns."""

from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated

import pandas as pd
import pyarrow as pa
import pytest
from builders import DAY, META, PRICES_SQL, Price, PriceInputs, PriceOutputs, copy, module, prices
from fi_core.data import Within

import job_framework as jf
from job_framework import changes, contract
from job_framework.contract import JobError
from job_framework.testing import frame, inputs


class Tick(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    at: jf.UtcDatetime
    note: str | None


def test_a_relative_sql_file_resolves_beside_the_declaring_module() -> None:
    dataset = jf.Query(Price, source="db", sql="sql/prices.sql", empty="allow")
    assert dataset.query == Path(__file__).resolve().parent / "sql" / "prices.sql"
    assert jf.Query(Price, source="db", sql=PRICES_SQL, empty="allow").query == PRICES_SQL


def test_a_file_input_resolves_beside_the_module_and_takes_how_to_read_it() -> None:
    plain = jf.File(Price, path="data/prices.csv", empty="not_ready")
    assert plain.query == str(Path(__file__).resolve().parent / "data" / "prices.csv")
    shaped = jf.File(Price, path="prices.csv", empty="allow", sep=";", skip_rows=2)
    assert getattr(shaped.query, "sep", None) == ";"


def test_an_input_is_named_by_its_attribute_and_given_reads_another() -> None:
    class Inputs(jf.Inputs):
        prices = jf.Query(Price, source="db", sql=PRICES_SQL, empty="allow", rename={"px": "close"})
        ticks = jf.Query(Tick, source="db", sql="SELECT 1", empty="allow", needs={"ids": list[str]}).given(ids=prices["security_id"])

    assert list(Inputs.declared()) == ["prices", "ticks"]
    assert Inputs.declared()["ticks"].depends_on() == ("prices",)
    given = inputs(Inputs, as_of=DAY)
    assert given.as_of_date == DAY
    assert list(given.ticks.columns) == ["security_id", "at", "note"]


def test_bind_params_are_names_and_survive_naming_and_given() -> None:
    with pytest.raises(TypeError, match="sequence of param names"):
        jf.Query(Price, source="db", sql="SELECT 1", empty="allow", bind_params="region")
    with pytest.raises(ValueError, match="repeats"):
        jf.Query(Price, source="db", sql="SELECT 1", empty="allow", bind_params=("a", "a"))

    class Inputs(jf.Inputs):
        prices = jf.Query(Price, source="db", sql="SELECT 1", empty="allow", bind_params=("start_date",))

    assert getattr(Inputs.declared()["prices"], "bind_params", None) == ("start_date",)


def test_write_modes_are_declared_with_their_columns() -> None:
    with pytest.raises(ValueError, match="names the rows it replaces"):
        jf.ReplaceWhere()
    with pytest.raises(ValueError, match="date or datetime column"):
        jf.Table(Price, destination="warehouse", table="t", write=jf.ReplaceWhere(date="close"))
    with pytest.raises(ValueError, match="does not have"):
        jf.Table(Price, destination="warehouse", table="t", write=jf.ReplaceWhere(matching=("nope",)))
    with pytest.raises(ValueError, match="may not be null"):
        jf.Table(Tick, destination="warehouse", table="t", write=jf.ReplaceWhere(matching=("note",)))
    with pytest.raises(ValueError, match="Upsert"):
        jf.Table(Price, destination="warehouse", table="t", write=jf.Upsert())
    with pytest.raises(TypeError, match="write is"):
        jf.Table(Price, destination="warehouse", table="t", write=jf.Replace)  # ty: ignore[invalid-argument-type] -- the class, not an instance
    with pytest.raises(ValueError, match=r"TABLE or SCHEMA\.TABLE"):
        jf.Table(Price, destination="warehouse", table="no spaces", write=jf.Append())
    with pytest.raises(ValueError, match="lower-case"):
        jf.Table(Price, destination="Warehouse", table="t", write=jf.Append())
    assert not jf.Table(Price, destination="warehouse", table="t", write=jf.Append()).rerun_safe


def test_a_file_sink_writes_parquet_or_csv_under_its_root() -> None:
    assert jf.FileSink(Price, destination="files", path="prices/{as_of_date}.csv", write=jf.Replace()).path == "prices/{as_of_date}.csv"
    with pytest.raises(ValueError, match=r"\.parquet or \.csv"):
        jf.FileSink(Price, destination="files", path="prices.xlsx", write=jf.Replace())
    for path in ("/abs.csv", "../up.csv", "C:/x.csv", "s3://bucket/x.csv"):
        with pytest.raises(ValueError, match="relative"):
            jf.FileSink(Price, destination="files", path=path, write=jf.Replace())
    with pytest.raises(TypeError, match="Replace"):
        jf.FileSink(Price, destination="files", path="p.csv", write=jf.Upsert())  # ty: ignore[invalid-argument-type] -- a write mode a file does not take


def test_outputs_are_declared_in_order_and_need_every_value() -> None:
    class Outputs(jf.Outputs):
        second = jf.Table(Price, destination="warehouse", table="b", write=jf.Append())
        first = jf.FileSink(Price, destination="files", path="a.csv", write=jf.Replace())

    assert list(Outputs.declared()) == ["second", "first"]
    with pytest.raises(TypeError, match="missing outputs"):
        Outputs(second=pd.DataFrame())
    with pytest.raises(TypeError, match="declares no outputs"):
        Outputs(second=pd.DataFrame(), first=pd.DataFrame(), third=pd.DataFrame())
    with pytest.raises(TypeError, match="DataFrame"):
        Outputs(second=pd.DataFrame(), first=[])
    made = Outputs(second=pd.DataFrame({"a": [1]}), first=pd.DataFrame())
    assert made.second["a"].tolist() == [1]
    assert isinstance(Outputs.second, jf.Table)


def test_a_job_module_exports_its_contract(tmp_path: Path) -> None:
    with pytest.raises(JobError, match="no Meta"):
        contract.read(module(tmp_path, Inputs=PriceInputs, Outputs=PriceOutputs, transform=copy))
    with pytest.raises(JobError, match="no Outputs"):
        contract.read(module(tmp_path, Meta=META, Inputs=PriceInputs, transform=copy))
    with pytest.raises(JobError, match="no transform"):
        contract.read(module(tmp_path, Meta=META, Inputs=PriceInputs, Outputs=PriceOutputs, transform=lambda: None))
    with pytest.raises(JobError, match="takes params"):
        contract.read(module(tmp_path, Meta=META, Inputs=PriceInputs, Outputs=PriceOutputs, transform=lambda inputs, params: copy(inputs)))
    with pytest.raises(JobError, match="check"):
        contract.read(module(tmp_path, Meta=META, Inputs=PriceInputs, Outputs=PriceOutputs, transform=copy, check=lambda inputs: []))
    job = contract.read(module(tmp_path, Meta=jf.Meta(owner="Contoso Data"), Inputs=PriceInputs, Outputs=PriceOutputs, transform=copy))
    assert (job.name, job.directory, job.default_params()) == ("contoso_job", tmp_path.resolve(), None)
    with pytest.raises(JobError, match="no job named"):
        contract.load("contoso_no_such_job")


def test_the_contract_checks_every_bound_param(tmp_path: Path) -> None:
    class Region(jf.Params):
        region: str = "emea"

    class Bound(jf.Inputs):
        prices = jf.Query(Price, source="db", sql="SELECT 1", empty="allow", bind_params=("region",))

    class Unknown(jf.Inputs):
        prices = jf.Query(Price, source="db", sql="SELECT 1", empty="allow", bind_params=("country",))

    class Scope(jf.Inputs):
        prices = jf.Query(Price, source="db", sql="SELECT 1", empty="allow", bind_params=("as_of_date",))

    def read(inputs: type[jf.Inputs], params: type[jf.Params] | None = Region) -> contract.Job:
        return contract.read(module(tmp_path, Meta=META, Inputs=inputs, Outputs=PriceOutputs, transform=copy, Params=params))

    assert read(Bound).query_bound_params() == ("region",)
    with pytest.raises(JobError, match="exports no Params"):
        read(Bound, None)
    with pytest.raises(JobError, match="does not declare"):
        read(Unknown)
    with pytest.raises(JobError, match="run's own bind"):
        read(Scope)


def test_a_transform_and_a_check_that_return_the_wrong_thing_are_refused(tmp_path: Path) -> None:
    job = contract.read(module(tmp_path, Meta=META, Inputs=PriceInputs, Outputs=PriceOutputs, transform=lambda inputs: inputs.prices, check=lambda inputs, outputs: "bad"))
    given = inputs(PriceInputs)
    with pytest.raises(JobError, match="not its Outputs"):
        job.run_transform(given, None)
    with pytest.raises(JobError, match="not a list of reasons"):
        job.run_check(given, copy(given), None)


def plan(outputs: jf.Outputs, as_of_date: date | None = DAY) -> changes.Planned:
    return next(iter(changes.plan(outputs, as_of_date).values()))


def test_replace_where_deletes_the_day_and_inserts_the_frame() -> None:
    planned = plan(PriceOutputs(daily_prices=frame(Price, {"security_id": "XS1", "price_date": DAY, "close": "1"})))
    assert planned.reasons == []
    assert planned.writes is not None
    assert planned.writes.delete is not None
    assert (planned.writes.delete.column, planned.writes.delete.day) == ("price_date", DAY)
    assert changes.delete_range(Price, planned.writes.delete) == Within("price_date", DAY, date(2026, 11, 6))


def test_an_insert_outside_the_delete_is_refused() -> None:
    planned = plan(PriceOutputs(daily_prices=frame(Price, {"security_id": "XS1", "price_date": date(2026, 11, 4), "close": "1"})))
    assert len(planned.reasons) == 1
    assert planned.reasons[0].startswith("daily_prices: 1 inserted rows are outside what the delete removes, so a rerun would insert them twice, such as security_id='XS1'")


def test_replace_where_needs_a_day() -> None:
    planned = plan(PriceOutputs(daily_prices=frame(Price)), as_of_date=None)
    assert planned.writes is None
    assert "--as-of" in planned.reasons[0]


def test_a_repeated_key_is_refused() -> None:
    row = {"security_id": "XS1", "price_date": DAY, "close": "1"}
    planned = plan(PriceOutputs(daily_prices=frame(Price, row, row)))
    assert len(planned.reasons) == 1
    assert planned.reasons[0].startswith("daily_prices: 1 keys appear more than once in its insert, such as security_id='XS1'")


def test_a_naive_datetime_or_a_rounded_decimal_is_refused() -> None:
    class Outputs(jf.Outputs):
        ticks = jf.Table(Tick, destination="warehouse", table="ticks", write=jf.Append())

    planned = plan(Outputs(ticks=pd.DataFrame({"security_id": ["XS1"], "at": [datetime(2026, 11, 5, 9)], "note": [None]})))
    assert planned.writes is None
    assert "naive" in planned.reasons[0]
    rounded = plan(PriceOutputs(daily_prices=pd.DataFrame({"security_id": ["XS1"], "price_date": [DAY], "close": [Decimal("1.0000001")]})))
    assert rounded.writes is None


def test_replace_where_matching_deletes_the_frames_values_and_nothing_for_no_rows() -> None:
    class Outputs(jf.Outputs):
        prices = jf.Table(Price, destination="warehouse", table="p", write=jf.ReplaceWhere(matching=("security_id",)))

    planned = plan(Outputs(prices=frame(Price, *({"security_id": "XS1", "price_date": day, "close": "1"} for day in (DAY, date(2026, 11, 4))))))
    assert planned.writes is not None
    assert planned.writes.delete is not None
    assert planned.writes.delete.matching is not None
    assert planned.writes.delete.matching.to_pylist() == [{"security_id": "XS1"}]
    assert planned.reasons == []
    empty = plan(Outputs(prices=frame(Price)))
    assert empty.writes is not None
    assert empty.writes.delete is not None
    assert empty.writes.delete.matching is not None
    assert empty.writes.delete.matching.num_rows == 0


def test_a_datetime_column_is_replaced_by_its_utc_day() -> None:
    class Outputs(jf.Outputs):
        ticks = jf.Table(Tick, destination="warehouse", table="ticks", write=jf.ReplaceWhere(date="at"))

    planned = plan(Outputs(ticks=pd.DataFrame({"security_id": ["XS1"], "at": [datetime(2026, 11, 5, 23, tzinfo=UTC)], "note": [None]})))
    assert planned.reasons == []
    assert planned.writes is not None
    assert planned.writes.delete is not None
    within = changes.delete_range(Tick, planned.writes.delete)
    assert within is not None
    assert (within.start, within.end) == (datetime(2026, 11, 5, tzinfo=UTC), datetime(2026, 11, 6, tzinfo=UTC))


def test_frame_fills_defaults_and_conforms() -> None:
    made = frame(Price, {"security_id": "XS1"}, {"security_id": "XS2", "close": "2.5"}, defaults={"price_date": DAY, "close": "1"})
    assert made["close"].tolist() == [Decimal("1.000000"), Decimal("2.500000")]
    with pytest.raises(TypeError, match="no columns"):
        frame(Price, {"nope": 1})
    with pytest.raises(TypeError, match="reads no datasets"):
        inputs(PriceInputs, nope=made)
    assert pa.Table.from_pandas(frame(Price)).num_rows == prices().num_rows


def test_job_code_finds_every_name_on_the_package() -> None:
    assert {"Meta", "Owner", "Row", "Params", "Inputs", "Outputs", "Query", "File", "Table", "FileSink", "ReplaceWhere", "Upsert", "Replace", "Append", "run", "replay", "load", "open_run"} <= set(
        jf.__all__
    )
    assert callable(jf.run)
    with pytest.raises(AttributeError):
        _ = jf.Ledger
