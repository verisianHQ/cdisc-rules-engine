"""A rule that fails outside any one dataset is reported as an execution error and the run carries on."""

from unittest.mock import MagicMock

from cdisc_rules_engine.enums.execution_status import ExecutionStatus
from scripts import run_sql_validation as rsv


def rule(core_id):
    return {
        "core_id": core_id,
        "standards": [],
        "conditions": {"all": [{"name": "get_dataset", "operator": "exists", "value": {"target": "AESEQ"}}]},
        "actions": [{"params": {"message": "AESEQ exists"}}],
    }


def test_a_rule_that_raises_is_reported_as_an_execution_error():
    engine = MagicMock()
    engine.sql_validate_single_rule.side_effect = RuntimeError("scope check broke")

    result = rsv.sql_validate_single_rule(engine, MagicMock(), rule("CORE-000001"), [])

    assert result.id == "CORE-000001"
    assert result.results == [
        {
            "executionStatus": ExecutionStatus.EXECUTION_ERROR.value,
            "dataset": None,
            "domain": None,
            "variables": [],
            "message": "rule execution error",
            "errors": [
                {
                    "dataset": None,
                    "error": "An unknown exception has occurred",
                    "message": "RuntimeError: scope check broke",
                }
            ],
        }
    ]


def test_a_rule_without_conditions_is_reported_as_an_execution_error():
    no_conditions = rule("CORE-000001")
    del no_conditions["conditions"]

    result = rsv.sql_validate_single_rule(MagicMock(), MagicMock(), no_conditions, [])

    assert result.results[0]["executionStatus"] == ExecutionStatus.EXECUTION_ERROR.value
