import pytest

from .helpers import assert_series_equals, create_sql_operators
from cdisc_rules_engine.models.sql_operation_result import SqlOperationResult


@pytest.mark.parametrize(
    "data,target,version,value_is_literal,external_dictionary_type,expected_result",
    [
        (
            {"target": ["2025-11-02", "2026-03-01"]},
            "target",
            "28.1",
            True,
            "meddra",
            [True, False],
        ),
        (
            {"target": ["2025-11-02", "2026-03-01"]},
            "target",
            "$version",
            False,
            "meddra",
            [True, False],
        ),
    ],
)
def test_sql_latest_available_exdict(
    data, target, version, value_is_literal, external_dictionary_type, expected_result
):
    sql_ops = create_sql_operators(
        data,
        extra_operation_variables={
            "$version": SqlOperationResult(query="SELECT '28.1' AS value", type="constant", subtype="Char")
        },
    )
    result = sql_ops.is_latest_available_external_dictionary_version(
        {
            "target": target,
            "version": version,
            "value_is_literal": value_is_literal,
            "external_dictionary_type": external_dictionary_type,
        }
    )
    assert_series_equals(result, expected_result)


@pytest.mark.parametrize(
    "dates,version,expected_result",
    [
        (["2024-06-01", "2024-09-01", "2026-10-15"], "27.1", [True, True, False]),
        (["2024-06", "2024", "2024-08-31T23:59"], "27.0", [True, True, True]),
        (["UNKNOWN", "2010-01-01", ""], "27.1", [True, True, True]),
        (["2016-01-01", "2016-01-01"], "9.1", [False, False]),
        # 23.0 was released 2020-03-01: a partial date counts as its earliest day, so March 2020 expects 23.0
        (["2020-03", "2020-03-01", "2020-02", "2020"], "22.1", [False, False, True, True]),
        (["2020-03", "2020-03-01", "2020-02", "2020"], "23.0", [True, True, True, True]),
    ],
)
def test_sql_latest_available_exdict_or_higher(dates, version, expected_result):
    sql_ops = create_sql_operators({"target": dates})
    result = sql_ops.is_latest_available_external_dictionary_version(
        {"target": "target", "version": version, "value_is_literal": True, "external_dictionary_type": "meddra"}
    )
    assert_series_equals(result, expected_result)
