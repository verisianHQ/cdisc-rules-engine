import pytest

from cdisc_rules_engine.data_service.merges.child import SqlChildMerge
from cdisc_rules_engine.data_service.postgresql_data_service import PostgresQLDataService
from .helpers import assert_series_equals, create_sql_operators, run_operator


@pytest.mark.parametrize(
    "data,comparator,is_literal,expected_result",
    [
        (
            {"target": ["A", "B", "C"], "VAR2": ["A", "B", "C"]},
            "VAR2",
            False,
            [True, True, True],
        ),
        (
            {"target": ["A", "B", "C"], "VAR2": ["A", "B", "C"]},
            "B",
            True,
            [False, True, False],
        ),
        (
            {"target": ["A", "B", "VAR2"], "VAR2": ["A", "B", "C"]},
            "VAR2",
            True,
            [False, False, True],
        ),
        (
            {"target": [2, 1.0, 1]},
            1,
            True,
            [False, True, True],
        ),
        (
            {"target": ["A", "B", ""], "VAR2": ["", "", ""]},
            "VAR2",
            False,
            [False, False, False],
        ),
        (
            {"target": ["A", "B", None], "VAR2": ["A", "B", "C"]},
            "",
            True,
            [False, False, False],
        ),
        (
            {"target": ["A", "B", "C"]},
            "$constant",
            False,
            [True, False, False],
        ),
    ],
)
def test_equal_to(data, comparator, is_literal, expected_result):
    sql_ops = create_sql_operators(data)
    result = sql_ops.equal_to({"target": "target", "comparator": comparator, "value_is_literal": is_literal})
    assert_series_equals(result, expected_result)


@pytest.mark.parametrize(
    "data,comparator,operator,expected_result",
    [
        (
            {
                "target": ["A", "B", "C"],
                "IDVAR": ["LBSEQ", "AESEQ", "LBSEQ"],
                "LBSEQ": ["D", "D", "C"],
                "AESEQ": ["E", "B", "E"],
            },
            "IDVAR",
            "equal_to",
            [False, True, True],
        ),
        (
            {
                "target": ["A", "B", "C"],
                "IDVAR": ["LBSEQ", "AESEQ", "LBSEQ"],
                "LBSEQ": ["D", "D", "C"],
                "AESEQ": ["E", "B", "E"],
            },
            "IDVAR",
            "not_equal_to",
            [True, False, False],
        ),
    ],
)
def test_equality_operators_value_is_reference(data, comparator, operator, expected_result):
    """Test equal_to and not_equal_to operators with value_is_reference=True for dynamic column comparison."""
    sql_ops = create_sql_operators(data)
    if operator == "equal_to":
        result = sql_ops.equal_to({"target": "target", "comparator": comparator, "value_is_reference": True})
    else:
        result = sql_ops.not_equal_to({"target": "target", "comparator": comparator, "value_is_reference": True})
    assert_series_equals(result, expected_result)


@pytest.mark.parametrize(
    "data,comparator,operator,expected_result",
    [
        (
            {
                "target": ["320", "2", "15"],
                "IDVAR": ["LBSEQ", "AESEQ", "LBSEQ"],
                "LBSEQ": [320, 21, 15],
                "AESEQ": [1, 2, 1],
            },
            "IDVAR",
            "equal_to",
            [True, True, True],
        ),
        (
            {
                "target": ["320", "2", "15"],
                "IDVAR": ["LBSEQ", "AESEQ", "LBSEQ"],
                "LBSEQ": [320, 21, 15],
                "AESEQ": [1, 2, 1],
            },
            "IDVAR",
            "not_equal_to",
            [False, False, False],
        ),
        (
            {
                "target": ["999", "5", "100"],
                "IDVAR": ["LBSEQ", "AESEQ", "LBSEQ"],
                "LBSEQ": [320, 21, 15],
                "AESEQ": [1, 2, 1],
            },
            "IDVAR",
            "equal_to",
            [False, False, False],
        ),
        (
            {
                "target": ["1", "2", "3"],
                "IDVAR": ["FLOATCOL", "FLOATCOL", "FLOATCOL"],
                "FLOATCOL": [1.0, 2.0, 3.0],
            },
            "IDVAR",
            "equal_to",
            [True, True, True],
        ),
    ],
)
def test_equality_operators_type_insensitive(data, comparator, operator, expected_result):
    sql_ops = create_sql_operators(data)

    if operator == "equal_to":
        result = sql_ops.equal_to(
            {
                "target": "target",
                "comparator": comparator,
                "value_is_reference": True,
                "type_insensitive": True,
            }
        )
    else:
        result = sql_ops.not_equal_to(
            {
                "target": "target",
                "comparator": comparator,
                "value_is_reference": True,
                "type_insensitive": True,
            }
        )

    assert_series_equals(result, expected_result)


@pytest.mark.parametrize(
    "data,comparator,expected_result",
    [
        (
            {"target": ["12", "abc", "1.5"], "VAR2": [12, 12, 1.5]},
            "VAR2",
            [True, False, True],
        ),
    ],
)
def test_equal_to_type_insensitive_numeric_safe_cast(data, comparator, expected_result):
    sql_ops = create_sql_operators(data)
    result = sql_ops.equal_to(
        {
            "target": "target",
            "comparator": comparator,
            "value_is_literal": False,
            "type_insensitive": "numeric",
        }
    )
    assert_series_equals(result, expected_result)


@pytest.mark.parametrize(
    "data,comparator,is_literal,expected_result",
    [
        (
            {"target": ["A", "B", "", "", None], "VAR2": ["A", "B", "C", None, None]},
            "VAR2",
            False,
            [False, False, True, False, False],
        ),
        (
            {"target": ["A", "B", "C"], "VAR2": ["A", "B", "C"]},
            "B",
            True,
            [True, False, True],
        ),
        (
            {"target": ["A", "", None]},
            None,
            False,
            [True, False, False],
        ),
        (
            {"target": ["A", "a", "b"]},
            "$constant",
            False,
            [False, True, True],
        ),
    ],
)
def test_not_equal_to(data, comparator, is_literal, expected_result):
    sql_ops = create_sql_operators(data)
    result = sql_ops.not_equal_to({"target": "target", "comparator": comparator, "value_is_literal": is_literal})
    assert_series_equals(result, expected_result)


@pytest.mark.parametrize(
    "data,comparator,is_literal,expected_result",
    [
        (
            {"target": ["A", "B", "C"], "VAR2": ["a", "b", "c"]},
            "VAR2",
            False,
            [True, True, True],
        ),
        (
            {"target": ["A", "b", "B"], "VAR2": ["A", "B", "C"]},
            "B",
            True,
            [False, True, True],
        ),
        (
            {"target": ["A", "a", "b"]},
            "$constant",
            False,
            [True, True, False],
        ),
    ],
)
def test_equal_to_case_insensitive(data, comparator, is_literal, expected_result):
    sql_ops = create_sql_operators(data)
    result = sql_ops.equal_to_case_insensitive(
        {"target": "target", "comparator": comparator, "value_is_literal": is_literal}
    )
    assert_series_equals(result, expected_result)


@pytest.mark.parametrize(
    "data,comparator,is_literal,expected_result",
    [
        (
            {"target": ["A", "B", "C"], "VAR2": ["a", "b", "c"]},
            "VAR2",
            False,
            [False, False, False],
        ),
        (
            {"target": ["A", "B", "C"], "VAR2": ["A", "B", "C"]},
            "b",
            True,
            [True, False, True],
        ),
        (
            {"target": ["A", "a", "b"]},
            "$constant",
            False,
            [False, False, True],
        ),
    ],
)
def test_not_equal_to_case_insensitive(data, comparator, is_literal, expected_result):
    sql_ops = create_sql_operators(data)
    result = sql_ops.not_equal_to_case_insensitive(
        {"target": "target", "comparator": comparator, "value_is_literal": is_literal}
    )
    assert_series_equals(result, expected_result)


@pytest.mark.parametrize(
    "data,target,comparator,expected_result",
    [
        (
            {"target": ["1", "1", "1"]},
            "$constant",
            "A",
            [True, True, True],
        ),
        (
            {"target": ["1", "1", "1"]},
            "$constant",
            "B",
            [False, False, False],
        ),
        (
            {"target": ["1", "1", "1"]},
            "$number",
            1,
            [True, True, True],
        ),
        (
            {"target": ["1", "1", "1"]},
            "$number",
            2,
            [False, False, False],
        ),
    ],
)
def test_operation_variable_as_target(data, target, comparator, expected_result):
    # Data is irrelevant here, just determines number of output rows
    sql_ops = create_sql_operators(data)
    result = sql_ops.equal_to({"target": target, "comparator": comparator, "value_is_literal": True})
    assert_series_equals(result, expected_result)


def test_not_equal_to_reference_reads_the_rdomain_parent_column(sdtm_standards_context):
    """CO linked to QS by VISITNUM, with LB (also carrying VISITNUM) joined first: one issue per unlinked CO row."""
    ds = PostgresQLDataService.instance()
    co = PostgresQLDataService.add_test_dataset(
        ds,
        "co",
        {
            "STUDYID": ["S1"] * 4,
            "DOMAIN": ["CO"] * 4,
            "RDOMAIN": ["LB", "QS", "QS", "QS"],
            "USUBJID": ["U1"] * 4,
            "IDVAR": ["LBSEQ", "VISITNUM", "VISITNUM", "VISITNUM"],
            "IDVARVAL": ["1", "1", "1.0", "9"],
        },
        sdtm_standards_context,
    )
    PostgresQLDataService.add_test_dataset(
        ds,
        "lb",
        {"STUDYID": ["S1"] * 2, "DOMAIN": ["LB"] * 2, "USUBJID": ["U1"] * 2, "LBSEQ": [1, 2], "VISITNUM": [1, 2]},
        sdtm_standards_context,
    )
    PostgresQLDataService.add_test_dataset(
        ds,
        "qs",
        {"STUDYID": ["S1"] * 3, "DOMAIN": ["QS"] * 3, "USUBJID": ["U1"] * 3, "QSSEQ": [1, 2, 3], "VISITNUM": [1] * 3},
        sdtm_standards_context,
    )
    merged = SqlChildMerge.perform_merge(pgi=ds.pgi, child=co, child_domain="CO", datasets=ds.datasets, merge_spec={})

    result = run_operator(
        {"dataset_id": merged.name, "data_service": ds, "dataset_metadata": ds.get_dataset_metadata("co")},
        "not_equal_to",
        {"target": "IDVARVAL", "comparator": "IDVAR", "value_is_reference": True, "type_insensitive": True},
    )
    # LBSEQ 1 matches; IDVARVAL 1 and 1.0 each match the three QS rows at visit 1; 9 matches nothing
    assert_series_equals(result, [False] * 7 + [True])


def test_not_equal_to_type_insensitive_numeric_ignores_float_noise():
    sql_ops = create_sql_operators(
        {
            "target": ["0.7", "0.3", "98.6", "5", "0.1", "120"],
            "VAR2": [0.1 * 7, 0.1 + 0.2, 98.60000000000001, 5.01, 0.11, 120.0],
        }
    )
    result = sql_ops.not_equal_to(
        {"target": "target", "comparator": "VAR2", "value_is_literal": False, "type_insensitive": "numeric"}
    )
    assert_series_equals(result, [False, False, False, True, True, False])


def test_not_equal_to_type_insensitive_numeric_keeps_whole_numbers_exact():
    sql_ops = create_sql_operators(
        {
            "target": ["1234567890123456", "12345678901234567890", "1234567890123456", "3", "1"],
            "VAR2": ["1234567890123457", "12345678901234567891", "1234567890123456.0", "2.9999999999999996", "1E0"],
        }
    )
    result = sql_ops.not_equal_to(
        {"target": "target", "comparator": "VAR2", "value_is_literal": False, "type_insensitive": "numeric"}
    )
    assert_series_equals(result, [True, True, False, False, False])
