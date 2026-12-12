from pathlib import Path

import pytest
from builders import META, PRICES_SQL, AppendOutputs, Price, price_job
from fi_core.environments import Environment
from fi_core.meta import Schedule

import job_framework as jf
from job_framework import manifest
from job_framework.contract import JobError


def test_a_job_without_params_runs_without_them(tmp_path: Path) -> None:
    entry = manifest.build([price_job(tmp_path)], repo="contoso-jobs").jobs[0]
    assert entry.args == ("run", "contoso_job", "--label", "run_kind=scheduled", "--label", "schedule=contoso_job", "--publish")
    assert (entry.partitioning, entry.date_arg, entry.retry_safe) == ("daily", "--as-of", True)
    assert [ref.uri for ref in entry.produces] == ["fi://table/warehouse/daily_prices"]


def test_an_append_is_not_retry_safe(tmp_path: Path) -> None:
    assert manifest.build([price_job(tmp_path, Outputs=AppendOutputs)], repo="contoso-jobs").jobs[0].retry_safe is False


def test_the_variables_a_run_reads_come_from_its_environment(tmp_path: Path) -> None:
    environment = Environment(
        "prod",
        "environments.toml",
        snapshot_root="${RUNS_URL}",
        sources={"db": {"kind": "mssql", "connection_string": "${DB_CONNECTION_STRING}", "write": {"connection_string": "${DB_WRITE}"}}},
        destinations={"warehouse": {"kind": "mssql", "connection_string": "${WH_CONNECTION_STRING}"}},
    )
    entry = manifest.build([price_job(tmp_path)], environment=environment, repo="contoso-jobs").jobs[0]
    assert set(entry.required_env_vars) == {"FI_ENVIRONMENT", "FI_ENVIRONMENTS", "RUNS_URL"}
    assert set(entry.required_secrets) == {"DB_CONNECTION_STRING", "WH_CONNECTION_STRING"}


class Floor(jf.Params):
    floor: int = 0


def test_params_are_scheduled_only_from_a_file_that_exists(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "contoso-jobs"\n', encoding="utf-8")
    job = price_job(tmp_path, Params=Floor)
    assert manifest.build([job], repo="contoso-jobs").jobs[0].args == ("run", "contoso_job", "--label", "run_kind=scheduled", "--label", "schedule=contoso_job", "--publish")  # the class's defaults
    (tmp_path / "params").mkdir()
    (tmp_path / "params" / "default.json").write_text('{"floor": 1}', encoding="utf-8")
    assert manifest.build([job], repo="contoso-jobs").jobs[0].args == (
        "run",
        "contoso_job",
        "--params",
        "params/default.json",
        "--label",
        "run_kind=scheduled",
        "--label",
        "schedule=contoso_job",
        "--publish",
    )


def test_a_schedule_naming_a_missing_params_file_is_refused(tmp_path: Path) -> None:
    meta = META.model_copy(update={"schedules": (Schedule(name="eod", cron="0 18 * * 1-5", params="params/eod.json"),)})
    with pytest.raises(JobError, match=r"params/eod\.json"):
        manifest.build([price_job(tmp_path, Params=Floor, Meta=meta)], repo="contoso-jobs")


def test_each_schedule_is_a_job_with_its_own_params(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "contoso-jobs"\n', encoding="utf-8")
    (tmp_path / "params").mkdir()
    (tmp_path / "params" / "eod.json").write_text('{"floor": 2}', encoding="utf-8")
    schedules = (Schedule(name="open", cron="0 9 * * 1-5", params="params/default.json"), Schedule(name="eod", cron="0 18 * * 1-5", params="params/eod.json"))
    jobs = manifest.build([price_job(tmp_path, Params=Floor, Meta=META.model_copy(update={"schedules": schedules}))], repo="contoso-jobs").jobs
    assert [(entry.name, entry.schedule, entry.args) for entry in jobs] == [
        ("contoso_job_eod", "0 18 * * 1-5", ("run", "contoso_job", "--params", "params/eod.json", "--label", "run_kind=scheduled", "--label", "schedule=contoso_job_eod", "--publish")),
        ("contoso_job_open", "0 9 * * 1-5", ("run", "contoso_job", "--label", "run_kind=scheduled", "--label", "schedule=contoso_job_open", "--publish")),
    ]


def test_meta_retry_safe_wins_over_the_outputs(tmp_path: Path) -> None:
    meta = META.model_copy(update={"retry_safe": True})
    assert manifest.build([price_job(tmp_path, Outputs=AppendOutputs, Meta=meta)], repo="contoso-jobs").jobs[0].retry_safe is True


def test_manifest_used_sources_sink_assets_alerting_snapshot_root_and_unique_names(tmp_path: Path) -> None:
    class MixedInputs(jf.Inputs):
        prices = jf.Dataset(
            "prices", Price, providers={"primary": jf.Provider("db_a", PRICES_SQL), "shadow": jf.Provider("db_b", PRICES_SQL), "unused": jf.Provider("db_c", PRICES_SQL)}, empty="allow"
        )
        local = jf.File(Price, path="local.csv", empty="allow")

    class MixedOutputs(jf.Outputs):
        daily = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))
        report = jf.FileSink(Price, destination="files", path="prices/{as_of_date}.csv", write=jf.Replace())
        feed = jf.HttpSink(Price, destination="api", path="/v1/prices", idempotent=True)

    job = price_job(tmp_path, Inputs=MixedInputs, Outputs=MixedOutputs, transform=lambda i: MixedOutputs(daily=i.prices, report=i.prices, feed=i.prices))
    env = Environment(
        "prod",
        "environments.toml",
        snapshot_root=None,
        sources={
            "db_a": {"kind": "mssql", "connection_string": "${DB_A_CONN}"},
            "db_b": {"kind": "mssql", "connection_string": "${DB_B_CONN}"},
            "db_c": {"kind": "mssql", "connection_string": "${DB_C_CONN}"},
        },
        destinations={
            "warehouse": {"kind": "mssql", "connection_string": "${WH_CONN}"},
            "files": {"kind": "file", "root": "${FILES_ROOT}"},
            "api": {"kind": "http", "base_url": "https://api.contoso.com", "headers": {"Authorization": "Bearer ${API_TOKEN}"}},
        },
        providers={"prices": jf.ShadowRoute("primary", "shadow")},
        alerting={"slack_webhook_url": "${SLACK_WEBHOOK_URL}"},
    )
    entry = manifest.build([job], environment=env, repo="contoso-jobs").jobs[0]
    assert [asset.uri for asset in entry.produces] == ["fi://table/warehouse/daily_prices", "fi://file/files/prices", "fi://http/api/v1/prices"]
    assert set(entry.required_secrets) == {"DB_A_CONN", "DB_B_CONN", "WH_CONN", "API_TOKEN", "SLACK_WEBHOOK_URL"}
    assert "DB_C_CONN" not in entry.required_secrets  # unused provider excluded
    assert "JOB_FRAMEWORK_SNAPSHOT_ROOT" in entry.required_env_vars  # snapshot_root is None

    # Duplicate job names in build() are refused
    with pytest.raises(JobError, match="repeats job names"):
        manifest.build([job, job], repo="contoso-jobs")


def test_unscoped_http_keys_do_not_protect_fresh_runs(tmp_path: Path) -> None:
    class Inputs(jf.Inputs):
        prices = jf.File(Price, path="prices.csv", empty="allow")

    class Outputs(jf.Outputs):
        feed = jf.HttpSink(Price, destination="api", path="/prices", idempotent=True)

    job = price_job(tmp_path, Inputs=Inputs, Outputs=Outputs, transform=lambda inputs: Outputs(feed=inputs.prices))
    assert not manifest.retry_safe(job)
