import io
import json

import pytest

from cdisc_rules_engine.enums.progress_parameter_options import ProgressParameterOptions
from cdisc_rules_engine.utilities.ingestion_progress import (
    IngestionPhase,
    JsonIngestionProgressReporter,
    get_ingestion_progress_reporter,
)
from cdisc_rules_engine.utilities.report_progress import JsonReportProgressReporter, get_report_progress_reporter
from cdisc_rules_engine.utilities.rule_progress import (
    JsonRuleProgressReporter,
    RuleProgressPhase,
    get_rule_progress_reporter,
)


def _events(stream: io.StringIO) -> list:
    return [json.loads(line) for line in stream.getvalue().splitlines()]


def test_ingestion_events_name_the_phase_and_file():
    stream = io.StringIO()
    reporter = JsonIngestionProgressReporter(stream)
    reporter.start(total_files=2, total_bytes=100, phase=IngestionPhase.DATASETS)
    for index, name in enumerate(["ae.xpt", "dm.xpt"]):
        reporter.start_file(index, 2, name, 50, 10)
        reporter.report_chunk(10)
        reporter.end_file(10)
    reporter.finish()

    assert _events(stream) == [
        {"type": "phase_start", "phase": "load_datasets", "total": 2},
        {"type": "progress", "phase": "load_datasets", "current": 1, "total": 2, "percent": 50, "item": "ae.xpt"},
        {"type": "progress", "phase": "load_datasets", "current": 2, "total": 2, "percent": 100, "item": "dm.xpt"},
        {"type": "phase_end", "phase": "load_datasets"},
    ]


def test_shared_ingestion_reporter_reports_each_load_as_its_own_phase():
    stream = io.StringIO()
    reporter = JsonIngestionProgressReporter(stream)
    for phase in (IngestionPhase.DICTIONARIES, IngestionPhase.CODELISTS, IngestionPhase.DATASETS):
        reporter.start(total_files=1, total_bytes=1, phase=phase)
        reporter.start_file(0, 1, f"{phase.value}.file", 1, 1)
        reporter.end_file(1)
        reporter.finish()

    progress = [event for event in _events(stream) if event["type"] == "progress"]
    assert [(event["phase"], event["current"], event["total"]) for event in progress] == [
        ("load_dictionaries", 1, 1),
        ("load_codelists", 1, 1),
        ("load_datasets", 1, 1),
    ]


def test_rule_events_count_rules_and_name_the_finished_rule():
    stream = io.StringIO()
    reporter = JsonRuleProgressReporter(stream)
    reporter.start(3)
    for index, rule_id in enumerate(["CORE-000001", "CORE-000002", "CORE-000003"]):
        reporter.start_rule(rule_id, index, 3)
        reporter.set_dataset("AE")
        reporter.set_phase(RuleProgressPhase.EXECUTING)
        reporter.end_rule()
    reporter.finish()

    events = _events(stream)
    assert events[0] == {"type": "phase_start", "phase": "validation", "total": 3}
    assert [(e["current"], e["percent"], e["item"]) for e in events[1:-1]] == [
        (1, 33, "CORE-000001"),
        (2, 66, "CORE-000002"),
        (3, 100, "CORE-000003"),
    ]
    assert events[-1] == {"type": "phase_end", "phase": "validation"}


def test_report_events_name_the_step():
    stream = io.StringIO()
    reporter = JsonReportProgressReporter(stream)
    reporter.start(2)
    reporter.start_step("Writing Issue Summary")
    reporter.end_step()
    reporter.start_step("Saving workbook to disk")
    reporter.end_step()
    reporter.finish()

    assert [(e["type"], e.get("item")) for e in _events(stream)] == [
        ("phase_start", None),
        ("progress", "Writing Issue Summary"),
        ("progress", "Saving workbook to disk"),
        ("phase_end", None),
    ]
    assert {e["phase"] for e in _events(stream)} == {"reporting"}


def test_empty_phase_starts_and_ends_without_progress():
    stream = io.StringIO()
    reporter = JsonRuleProgressReporter(stream)
    reporter.start(0)
    reporter.finish()
    reporter.finish()

    assert _events(stream) == [
        {"type": "phase_start", "phase": "validation", "total": 0},
        {"type": "phase_end", "phase": "validation"},
    ]


@pytest.mark.parametrize(
    "factory, expected",
    [
        (get_ingestion_progress_reporter, JsonIngestionProgressReporter),
        (get_rule_progress_reporter, JsonRuleProgressReporter),
        (get_report_progress_reporter, JsonReportProgressReporter),
    ],
)
def test_json_option_selects_json_reporters(factory, expected):
    assert isinstance(factory(ProgressParameterOptions.JSON.value), expected)
