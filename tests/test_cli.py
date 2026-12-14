"""The `job` command line and the Python API, on the example job in a repo folder with a dev environment."""

import json
from pathlib import Path

import pytest

import job_framework as jf
from job_framework.cli import main
from job_framework.example import job as example

EXAMPLE = "job_framework.example.job"
ENVIRONMENTS = """
[environments.dev]
snapshot_root = "snapshots"

[environments.dev.destinations.warehouse]
kind = "parquet-table"
root = "warehouse"

[environments.prod]
"""


@pytest.fixture
def here(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A repo folder to run `job` in, with a dev environment that writes Parquet tables."""
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "contoso-jobs"\n', encoding="utf-8")
    (tmp_path / "environments.toml").write_text(ENVIRONMENTS, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    for name in ("FI_ENVIRONMENT", "FI_ENVIRONMENTS", "JOB_FRAMEWORK_SNAPSHOT_ROOT", "JOB_FRAMEWORK_SNAPSHOT_MODE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("JOB_FRAMEWORK_LOG_LEVEL", "WARNING")
    return tmp_path


def run_id(capsys: pytest.CaptureFixture[str]) -> str:
    return capsys.readouterr().out.split()[1].rstrip(":")


def test_run_on_the_fixture_then_publish_to_dev_tables(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["run", EXAMPLE, "--fixture"]) == 0
    out = capsys.readouterr().out
    assert "checked (exit 0), 2026-11-05" in out
    assert "frames_saved=false" in out
    assert main(["run", EXAMPLE, "--fixture", "--publish"]) == 0
    assert (here / "warehouse" / "daily_positions.parquet").exists()
    assert "publish warehouse: committed" in capsys.readouterr().out


def test_show_diff_replay_and_regress(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main(["run", EXAMPLE, "--fixture", "--snapshot-mode", "full"])
    older = run_id(capsys)
    main(["run", EXAMPLE, "--fixture", "--snapshot-mode", "full", "--param", "include_closed_accounts=true", "--label", "who=dana"])
    newer = run_id(capsys)
    assert main(["show", newer, "--json"]) == 0
    shown = json.loads(capsys.readouterr().out)
    assert (shown["run_id"], shown["labels"], shown["params_source"]) == (newer, {"who": "dana"}, "defaults + --param include_closed_accounts")
    assert main(["diff", older, newer]) == 5  # the closed account's trades count now
    assert "1 added" in capsys.readouterr().out
    assert main(["replay", newer]) == 0
    assert f"replayed {newer} as" in capsys.readouterr().out
    assert main(["show", "latest"]) == 1  # fixture runs and replays are never latest
    assert main(["regress", EXAMPLE, "--last", "2"]) == 0
    assert "0 replayed, 0 changed, 0 errors, 0 skipped" in capsys.readouterr().out


def test_a_run_from_a_saved_run_takes_its_day(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main(["run", EXAMPLE, "--fixture", "--snapshot-mode", "full"])
    saved = run_id(capsys)
    assert main(["run", EXAMPLE, "--from-run", saved]) == 0
    assert "2026-11-05" in capsys.readouterr().out
    del here


def test_mistakes_exit_1_or_2(here: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert main(["run", EXAMPLE, "--fixture", "--param", "nope"]) == 2
    assert main(["run", EXAMPLE, "--fixture", "--param", "include_closed_accounts=maybe"]) == 1
    assert main(["run", EXAMPLE, "--data", str(here / "missing")]) == 1
    assert main(["run", "contoso_no_such_job"]) == 1
    assert main(["run", EXAMPLE, "--fixture", "--env-file", "missing.env"]) == 1
    monkeypatch.setenv("FI_ENVIRONMENT", "prod")
    assert main(["run", EXAMPLE, "--fixture"]) == 1  # prod never overrides its inputs
    assert main(["run", EXAMPLE, "--as-of", "2026-11-05", "--publish"]) == 1  # prod defines no destinations


def test_list_prints_the_listed_jobs(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["list"]) == 0
    assert capsys.readouterr().err == ""
    del here


def test_the_python_api_runs_loads_opens_and_replays(here: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JOB_FRAMEWORK_SNAPSHOT_ROOT", str(here / "snapshots"))  # the example's repo is this one
    result = jf.run(example, fixture=True, params={"include_closed_accounts": True}, snapshot_mode="full")
    assert result.ok
    assert result.record.outputs["positions"].rows["insert"] == 4
    assert result.record.params_source == "api"
    with pytest.raises(LookupError, match="no latest run"):
        jf.replay(example)  # a fixture run is a what-if, never latest
    assert jf.replay(example, result.record.run_id).same
    assert jf.open_run(example, result.record.run_id).record().run_id == result.record.run_id
    assert jf.open_run(EXAMPLE, result.record.run_id, snapshot_root=str(here / "snapshots")).run_id == result.record.run_id
    loaded = jf.load(example, fixture=True)
    assert (len(loaded.frames["trades"]), loaded.as_of_date) == (5, result.record.as_of_date)
    assert jf.run(example, fixture=True, params=example.Params(include_closed_accounts=True)).ok
    with pytest.raises(FileNotFoundError):
        jf.run(example, data=["missing"])
