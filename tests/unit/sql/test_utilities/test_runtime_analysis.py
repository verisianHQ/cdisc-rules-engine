import itertools
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner

import core
from cdisc_rules_engine.utilities.runtime_analysis import read_runtime_analysis, write_runtime_analysis
from cdisc_rules_engine.utilities.utils import generate_report_filename
from scripts import run_sql_validation as rsv

RUN_TIME = "2026-10-29T12:13:39.123456"
VALIDATE_ARGS = ["-s", "sdtmig", "-v", "3.4", "-dp", "tests/resources/clinical_data/xpt/sdtm/ae.xpt", "-mem"]


def test_report_filename_without_tag_is_unchanged():
    assert generate_report_filename(RUN_TIME) == "CORE-Report-2026-10-29T12-13-39"


def test_report_filename_with_tag():
    assert generate_report_filename(RUN_TIME, "mBigNexara1") == "CORE-Report_mBigNexara1_2026-10-29T12-13-39"


def test_write_then_read_runtime_analysis(tmp_path):
    path = tmp_path / "reports" / "run.csv"
    write_runtime_analysis(str(path), {"CORE-000001": 12.3456, "CORE-000002": 0.5})
    assert path.read_text().splitlines() == ["core_id,runtime_ms", "CORE-000001,12.346", "CORE-000002,0.500"]
    assert read_runtime_analysis(str(path)) == {"CORE-000001": 12.346, "CORE-000002": 0.5}


def run_validate(extra_args):
    with patch.object(core, "run_sql_validation") as run:
        result = CliRunner().invoke(core.validate, VALIDATE_ARGS + extra_args)
    return result, run


def test_runtime_analysis_file_is_named_after_the_tagged_report():
    result, run = run_validate(["-crt", "mStudy1", "-ra"])
    assert result.exit_code == 0, result.output
    args = run.call_args.args[0]
    assert args.output.startswith("CORE-Report_mStudy1_")
    assert args.runtime_analysis_path == f"{args.output}.runtime.csv"


def test_report_name_is_generated_at_run_time_without_a_tag():
    result, run = run_validate([])
    assert result.exit_code == 0, result.output
    assert run.call_args.args[0].output.startswith("CORE-Report-")


def test_without_runtime_analysis_no_file_is_written():
    result, run = run_validate(["-crt", "mStudy1"])
    assert result.exit_code == 0, result.output
    assert run.call_args.args[0].runtime_analysis_path is None


def test_custom_run_tag_is_ignored_when_output_is_given(caplog):
    result, run = run_validate(["-crt", "mStudy1", "-ra", "-o", "reports/result"])
    assert result.exit_code == 0, result.output
    args = run.call_args.args[0]
    assert args.output == "reports/result"
    assert args.runtime_analysis_path == "reports/result.runtime.csv"
    assert "--custom-run-tag is ignored" in caplog.text


@pytest.mark.parametrize(
    "tag", ["", " ", "a/b", "a\\b", "a:b", "a?b", "a*b", 'a"b', "a<b", "a>b", "a|b", "a\tb", "a\x00b", "a\x1fb"]
)
def test_custom_run_tag_that_is_empty_or_not_valid_in_a_file_name_is_rejected(tag):
    result, run = run_validate(["-crt", tag])
    assert result.exit_code == 2
    run.assert_not_called()


@pytest.fixture
def mocked_run(monkeypatch):
    """Runs two mocked rules, each taking 1 s, without a database."""
    rules = [{"core_id": "CORE-000001"}, {"core_id": "CORE-000002"}]
    monkeypatch.setattr(rsv, "get_rules", lambda args: rules)
    for name in (
        "get_library_metadata_from_cache",
        "StandardsFactory",
        "PostgresQLDataService",
        "SQLRulesEngine",
        "ReportFactory",
        "sql_validate_single_rule",
    ):
        monkeypatch.setattr(rsv, name, MagicMock())
    monkeypatch.setattr(rsv, "get_supplied_inputs", lambda *args: set())
    monkeypatch.setattr(rsv, "get_missing_inputs", lambda *args: [])
    # each rule's timer reads the clock twice, 1 s apart
    ticks = itertools.count()
    monkeypatch.setattr(rsv.time, "perf_counter", lambda: float(next(ticks)))

    def run(progress: str, runtime_analysis_path: str = None):
        rsv.run_sql_validation(
            MagicMock(
                log_level="disabled", progress=progress, output="report", runtime_analysis_path=runtime_analysis_path
            )
        )

    return run


RUNTIME_ANALYSIS_LINES = ["core_id,runtime_ms", "CORE-000001,1000.000", "CORE-000002,1000.000"]


def test_run_writes_rule_runtimes_to_the_runtime_analysis_file(capsys, tmp_path, mocked_run):
    path = tmp_path / "run.csv"
    mocked_run("disabled", str(path))
    assert path.read_text().splitlines() == RUNTIME_ANALYSIS_LINES
    assert capsys.readouterr().out.splitlines()[-2:] == ["Output: report", f"Runtime analysis: {path}"]


def test_run_with_json_progress_writes_the_file_and_names_it_in_the_summary(capsys, tmp_path, mocked_run):
    path = tmp_path / "run.csv"
    mocked_run("json", str(path))
    assert path.read_text().splitlines() == RUNTIME_ANALYSIS_LINES
    # every line must still be JSON
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert events[-1]["type"] == "summary"
    assert events[-1]["runtime_analysis"] == str(path)


@pytest.mark.parametrize("progress", ["disabled", "json"])
def test_run_without_runtime_analysis_writes_no_file(capsys, tmp_path, monkeypatch, mocked_run, progress):
    monkeypatch.chdir(tmp_path)
    mocked_run(progress)
    assert list(tmp_path.iterdir()) == []
    out = capsys.readouterr().out
    assert "Runtime analysis" not in out
    if progress == "json":
        assert json.loads(out.splitlines()[-1])["runtime_analysis"] is None


def write_before_and_after(folder: Path):
    before = folder / "before.csv"
    after = folder / "after.csv"
    # runtime changes: 0%, +50%, -40%, -20%; shares before: 50%, 20%, 20%, 10%; after: 50%, 30%, 12%, 8%
    write_runtime_analysis(
        str(before), {"CORE-000001": 500.0, "CORE-000002": 200.0, "CORE-000003": 200.0, "CORE-000004": 100.0}
    )
    write_runtime_analysis(
        str(after),
        {"CORE-000001": 500.0, "CORE-000002": 300.0, "CORE-000003": 120.0, "CORE-000004": 80.0, "CORE-000005": 0.0},
    )
    return str(before), str(after)


@pytest.fixture
def runtime_analysis_dir(tmp_path, monkeypatch):
    write_before_and_after(tmp_path)
    monkeypatch.chdir(tmp_path)
    return tmp_path


def run_compare(*args: str):
    # through the core.py CLI, as users run it
    return CliRunner().invoke(core.cli, ["compare-runtime-analysis", *args])


def compare(folder: Path, before: dict, after: dict, *options: str) -> list:
    write_runtime_analysis(str(folder / "before.csv"), before)
    write_runtime_analysis(str(folder / "after.csv"), after)
    result = run_compare("before.csv", "after.csv", *options)
    assert result.exit_code == 0, result.output
    return result.output.splitlines()


def test_compare_runtime_analysis(runtime_analysis_dir):
    result = run_compare("before.csv", "after.csv", "-pc", "25")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        "Total runtime: 1.0s -> 1.0s (+0%)",
        "2 of 4 rules changed by more than 25%",
        "CORE-000002 runtime: +50%, 200.0ms -> 300.0ms (20.00% -> 30.00% of total runtime)",
        "CORE-000003 runtime: -40%, 200.0ms -> 120.0ms (20.00% -> 12.00% of total runtime)",
        "Rules only in the second run: CORE-000005",
    ]


def test_compare_runtime_analysis_only_flags_the_rule_that_changed(runtime_analysis_dir):
    # the other two rules' shares go from 25% to 45%, but their runtimes don't change
    before = {"CORE-000001": 500.0, "CORE-000002": 250.0, "CORE-000003": 250.0}
    after = {"CORE-000001": 50.0, "CORE-000002": 250.0, "CORE-000003": 250.0}
    assert compare(runtime_analysis_dir, before, after, "-pc", "25") == [
        "Total runtime: 1.0s -> 550.0ms (-45%)",
        "1 of 3 rules changed by more than 25%",
        "CORE-000001 runtime: -90%, 500.0ms -> 50.0ms (50.00% -> 9.09% of total runtime)",
    ]


def test_compare_runtime_analysis_flags_rules_that_all_slowed_down_the_same(runtime_analysis_dir):
    # all the shares stay the same, but every rule takes twice as long
    before = {"CORE-000001": 500.0, "CORE-000002": 250.0, "CORE-000003": 250.0}
    after = {"CORE-000001": 1000.0, "CORE-000002": 500.0, "CORE-000003": 500.0}
    assert compare(runtime_analysis_dir, before, after, "-pc", "25") == [
        "Total runtime: 1.0s -> 2.0s (+100%)",
        "3 of 3 rules changed by more than 25%",
        "CORE-000001 runtime: +100%, 500.0ms -> 1.0s (50.00% -> 50.00% of total runtime)",
        "CORE-000002 runtime: +100%, 250.0ms -> 500.0ms (25.00% -> 25.00% of total runtime)",
        "CORE-000003 runtime: +100%, 250.0ms -> 500.0ms (25.00% -> 25.00% of total runtime)",
    ]


def test_compare_runtime_analysis_flags_changes_beyond_the_threshold_either_way(runtime_analysis_dir):
    # +25% and -25% only reach the threshold, +26% and -26% go beyond it
    before = {"CORE-000001": 400.0, "CORE-000002": 400.0, "CORE-000003": 400.0, "CORE-000004": 400.0}
    after = {"CORE-000001": 500.0, "CORE-000002": 300.0, "CORE-000003": 504.0, "CORE-000004": 296.0}
    assert compare(runtime_analysis_dir, before, after, "-pc", "25")[1:] == [
        "2 of 4 rules changed by more than 25%",
        "CORE-000003 runtime: +26%, 400.0ms -> 504.0ms (25.00% -> 31.50% of total runtime)",
        "CORE-000004 runtime: -26%, 400.0ms -> 296.0ms (25.00% -> 18.50% of total runtime)",
    ]


def test_compare_runtime_analysis_leaves_out_rules_below_minimum_runtime_in_both_runs(runtime_analysis_dir):
    before, after = "before.csv", "after.csv"
    without_minimum = run_compare(before, after, "-pc", "15")
    assert (
        "CORE-000004 runtime: -20%, 100.0ms -> 80.0ms (10.00% -> 8.00% of total runtime)"
        in without_minimum.output.splitlines()
    )

    # CORE-000004 is under 15% of the total in both runs, CORE-000003 only in the second one
    result = run_compare(before, after, "-pc", "15", "-mpr", "15")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        "Total runtime: 1.0s -> 1.0s (+0%)",
        "2 of 3 rules taking at least 15% of the total runtime in either run changed by more than 15%",
        "CORE-000002 runtime: +50%, 200.0ms -> 300.0ms (20.00% -> 30.00% of total runtime)",
        "CORE-000003 runtime: -40%, 200.0ms -> 120.0ms (20.00% -> 12.00% of total runtime)",
        "Rules only in the second run: CORE-000005",
    ]


def test_compare_runtime_analysis_takes_paths_from_anywhere(runtime_analysis_dir, monkeypatch):
    other_folder = runtime_analysis_dir / "other"
    other_folder.mkdir()
    monkeypatch.chdir(other_folder)
    result = run_compare("../before.csv", str(runtime_analysis_dir / "after.csv"), "-pc", "25")
    assert result.exit_code == 0, result.output
    assert result.output.splitlines()[1] == "2 of 4 rules changed by more than 25%"

    missing = run_compare("missing.csv", "../after.csv", "-pc", "25")
    assert missing.exit_code == 2
    assert "'missing.csv' does not exist" in missing.output


def test_compare_runtime_analysis_leaves_out_rules_under_minimum_seconds_in_both_runs(runtime_analysis_dir):
    # CORE-000002 is under 0.5s in both runs, CORE-000003 only in the first one
    before = {"CORE-000001": 2000.0, "CORE-000002": 100.0, "CORE-000003": 100.0}
    after = {"CORE-000001": 3000.0, "CORE-000002": 400.0, "CORE-000003": 600.0}
    assert compare(runtime_analysis_dir, before, after, "-pc", "25", "-mr", "0.5")[1:] == [
        "2 of 2 rules taking at least 0.5s in either run changed by more than 25%",
        "CORE-000003 runtime: +500%, 100.0ms -> 600.0ms (4.55% -> 15.00% of total runtime)",
        "CORE-000001 runtime: +50%, 2.0s -> 3.0s (90.91% -> 75.00% of total runtime)",
    ]


def test_compare_runtime_analysis_applies_both_minimums(runtime_analysis_dir):
    # CORE-000002 reaches 1s but stays under 5% of the total, CORE-000003 reaches 5% but stays under 1s
    before = {"CORE-000001": 24000.0, "CORE-000002": 1000.0, "CORE-000003": 50.0}
    after = {"CORE-000001": 2000.0, "CORE-000002": 100.0, "CORE-000003": 400.0}
    assert compare(runtime_analysis_dir, before, after, "-pc", "25", "-mpr", "5", "-mr", "1")[1:] == [
        "1 of 1 rules taking at least 5% of the total runtime and 1s in either run changed by more than 25%",
        "CORE-000001 runtime: -92%, 24.0s -> 2.0s (95.81% -> 80.00% of total runtime)",
    ]
