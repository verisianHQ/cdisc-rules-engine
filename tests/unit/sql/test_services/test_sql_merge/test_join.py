import pandas as pd
import pytest

from cdisc_rules_engine.constants.metadata_columns import SOURCE_ROW_NUMBER
from cdisc_rules_engine.data_service.merges.join import SqlJoinMerge
from cdisc_rules_engine.data_service.postgresql_data_service import (
    PostgresQLDataService,
)
from cdisc_rules_engine.data_service.util import numeric_aware_equals_sql
from cdisc_rules_engine.exceptions.custom_exceptions import (
    ColumnNotFoundError,
    InvalidMatchKeyError,
    MatchDatasetNotFoundError,
)
from cdisc_rules_engine.standards.default_standards_context import (
    DefaultStandardsContext,
)

SIMPLE_DATA = {
    "left": {"key": [1, 2, 3], "name": ["Alice", "Bob", "Charlie"]},
    "right": {"key": [1, 2, 4], "age": [30, 25, 40]},
}


@pytest.mark.parametrize(
    "data",
    [SIMPLE_DATA],
)
@pytest.mark.parametrize(
    "type, expected",
    [
        (
            "INNER",
            [
                {"key": 1, "name": "Alice", "age": 30},
                {"key": 2, "name": "Bob", "age": 25},
            ],
        ),
        (
            "LEFT",
            [
                {"key": 1, "name": "Alice", "age": 30},
                {"key": 2, "name": "Bob", "age": 25},
                {"key": 3, "name": "Charlie", "age": None},
            ],
        ),
        (
            "RIGHT",
            [
                {"key": 1, "name": "Alice", "age": 30},
                {"key": 2, "name": "Bob", "age": 25},
                {"key": None, "name": None, "age": 40},
            ],
        ),
        (
            "FULL OUTER",
            [
                {"key": 1, "name": "Alice", "age": 30},
                {"key": 2, "name": "Bob", "age": 25},
                {"key": 3, "name": "Charlie", "age": None},
                {"key": None, "name": None, "age": 40},
            ],
        ),
    ],
)
def test_join(data, type, expected):
    ds = PostgresQLDataService.instance()
    PostgresQLDataService.add_test_dataset(ds, "l", data["left"], DefaultStandardsContext())
    PostgresQLDataService.add_test_dataset(ds, "r", data["right"], DefaultStandardsContext())

    # Perform the join operation
    schema = SqlJoinMerge.perform_join(
        ds.pgi, ds.pgi.schema.get_table("l"), ds.pgi.schema.get_table("r"), ["key"], ["key"], type
    )

    assert schema.get_column("key") is not None
    assert schema.get_column("name") is not None
    assert schema.get_column("age") is not None
    assert schema.get_column("r.age") is not None
    assert ds.pgi.schema.get_table(schema.name) == schema

    age = schema.get_column_hash("age")
    ds.pgi.execute_sql(f"SELECT key::int, name, {age}::int AS age FROM {schema.hash} ORDER BY id")
    result = pd.DataFrame(ds.pgi.fetch_all())
    assert pd.DataFrame(expected).equals(result)


@pytest.mark.parametrize(
    "data, expected",
    [
        (
            {
                "left": {
                    "key": [1, 1, 2, 2, 3],
                    "key2": [1, 2, 1, 2, 1],
                    "name": ["Alice A", "Alice B", "Bob A", "Bob B", "Charlie"],
                },
                "right": {
                    "key1": [1, 1, 2, 3, 4],
                    "key2": [1, 2, 2, 1, 1],
                    "age": [10, 20, 30, 40, 50],
                    "name": ["AA", "AB", "BB", "C", "D"],
                },
            },
            [
                {"key": 1, "key2": 1, "name": "Alice A", "age": 10, "r.name": "AA"},
                {"key": 1, "key2": 2, "name": "Alice B", "age": 20, "r.name": "AB"},
                {"key": 2, "key2": 2, "name": "Bob B", "age": 30, "r.name": "BB"},
                {"key": 3, "key2": 1, "name": "Charlie", "age": 40, "r.name": "C"},
            ],
        ),
    ],
)
def test_multiple_keys(data, expected):
    ds = PostgresQLDataService.instance()
    PostgresQLDataService.add_test_dataset(ds, "l", data["left"], DefaultStandardsContext())
    PostgresQLDataService.add_test_dataset(ds, "r", data["right"], DefaultStandardsContext())

    # Perform the join operation
    schema = SqlJoinMerge.perform_join(
        ds.pgi, ds.pgi.schema.get_table("l"), ds.pgi.schema.get_table("r"), ["key", "key2"], ["key1", "key2"]
    )

    assert schema.get_column("key") is not None
    assert schema.get_column("name") is not None
    assert schema.get_column("age") is not None
    assert schema.get_column("r.age") is not None
    assert schema.get_column("r.name") is not None
    assert ds.pgi.schema.get_table(schema.name) == schema

    ds.pgi.execute_sql(
        f"""SELECT
                key::int,
                key2::int,
                name,
                {schema.get_column_hash("age")}::int AS age,
                {schema.get_column_hash("r.name")} as "r.name"
            FROM {schema.hash}
            ORDER BY id"""
    )
    result = pd.DataFrame(ds.pgi.fetch_all())
    assert pd.DataFrame(expected).equals(result)


@pytest.mark.parametrize(
    "data",
    [SIMPLE_DATA],
)
def test_table_not_in_data(data):
    ds = PostgresQLDataService.instance()
    PostgresQLDataService.add_test_dataset(ds, "l", data["left"], DefaultStandardsContext())
    PostgresQLDataService.add_test_dataset(ds, "r", data["right"], DefaultStandardsContext())

    # Perform the join operation
    with pytest.raises(Exception):
        SqlJoinMerge.perform_join(
            ds.pgi, ds.pgi.schema.get_table("l"), ds.pgi.schema.get_table("unknown"), ["key", "key2"], ["key1", "key2"]
        )


def test_join_merge_with_absent_match_dataset_skips():
    ds = PostgresQLDataService.instance()
    context = DefaultStandardsContext()
    PostgresQLDataService.add_test_dataset(ds, "dm", {"USUBJID": ["U1"], "DTHFL": ["Y"]}, context)

    with pytest.raises(MatchDatasetNotFoundError, match="Match dataset SS is not present"):
        context.perform_merge(
            data_service=ds,
            original="dm",
            dataset_metadata=ds.get_dataset_metadata("dm"),
            merge_spec={"domain_name": "SS", "match_key": ["USUBJID"]},
            rule={},
        )


@pytest.mark.parametrize(
    "data",
    [SIMPLE_DATA],
)
def test_column_not_in_data(data):
    ds = PostgresQLDataService.instance()
    PostgresQLDataService.add_test_dataset(ds, "l", data["left"], DefaultStandardsContext())
    PostgresQLDataService.add_test_dataset(ds, "r", data["right"], DefaultStandardsContext())

    # Perform the join operation
    with pytest.raises(InvalidMatchKeyError, match="Match key KEY1 is not a variable in any dataset in the study"):
        SqlJoinMerge.perform_join(
            ds.pgi, ds.pgi.schema.get_table("l"), ds.pgi.schema.get_table("r"), ["key", "key2"], ["key1", "key2"]
        )


def test_key_missing_from_both_sides_but_in_study_skips():
    ds = PostgresQLDataService.instance()
    context = DefaultStandardsContext()
    PostgresQLDataService.add_test_dataset(ds, "ts", {"TSPARMCD": ["STYPE"], "TSVAL": ["INTERVENTIONAL"]}, context)
    PostgresQLDataService.add_test_dataset(ds, "ta", {"ARMCD": ["A"], "ETCD": ["SCRN"]}, context)
    PostgresQLDataService.add_test_dataset(ds, "dm", {"USUBJID": ["U1"], "ARMCD": ["A"]}, context)

    with pytest.raises(ColumnNotFoundError, match="Column 'USUBJID' not found in table 'ts'"):
        SqlJoinMerge.perform_join(
            ds.pgi, ds.pgi.schema.get_table("ts"), ds.pgi.schema.get_table("ta"), ["USUBJID"], ["USUBJID"]
        )


def test_missing_key_on_merged_table_does_not_name_it():
    """A chained merge's left side is a derived table whose name holds column hashes - keep it out of the message."""
    ds = PostgresQLDataService.instance()
    context = DefaultStandardsContext()
    PostgresQLDataService.add_test_dataset(ds, "ae", {"USUBJID": ["U1"], "AETERM": ["Headache"]}, context)
    PostgresQLDataService.add_test_dataset(ds, "dm", {"USUBJID": ["U1"], "ARMCD": ["A"]}, context)
    PostgresQLDataService.add_test_dataset(ds, "tv", {"VISITNUM": [1], "VISIT": ["Day 1"]}, context)
    merged = SqlJoinMerge.perform_join(
        ds.pgi, ds.pgi.schema.get_table("ae"), ds.pgi.schema.get_table("dm"), ["USUBJID"], ["USUBJID"]
    )

    with pytest.raises(ColumnNotFoundError) as e:
        SqlJoinMerge.perform_join(ds.pgi, merged, ds.pgi.schema.get_table("tv"), ["VISITNUM"], ["VISITNUM"])

    assert e.value.message == "Column 'VISITNUM' not found in dataset"


@pytest.mark.parametrize(
    "data",
    [SIMPLE_DATA],
)
def test_wrong_column_number(data):
    ds = PostgresQLDataService.instance()
    PostgresQLDataService.add_test_dataset(ds, "l", data["left"], DefaultStandardsContext())
    PostgresQLDataService.add_test_dataset(ds, "r", data["right"], DefaultStandardsContext())

    # Perform the join operation
    with pytest.raises(Exception):
        SqlJoinMerge.perform_join(
            ds.pgi, ds.pgi.schema.get_table("l"), ds.pgi.schema.get_table("r"), ["key", "key2"], ["key1"]
        )


@pytest.mark.parametrize(
    "data",
    [SIMPLE_DATA],
)
def test_run_twice(data):
    ds = PostgresQLDataService.instance()
    PostgresQLDataService.add_test_dataset(ds, "l", data["left"], DefaultStandardsContext())
    PostgresQLDataService.add_test_dataset(ds, "r", data["right"], DefaultStandardsContext())

    # Perform the join operation
    schema = SqlJoinMerge.perform_join(
        ds.pgi, ds.pgi.schema.get_table("l"), ds.pgi.schema.get_table("r"), ["key"], ["key"]
    )

    schema2 = SqlJoinMerge.perform_join(
        ds.pgi, ds.pgi.schema.get_table("l"), ds.pgi.schema.get_table("r"), ["key"], ["key"]
    )

    assert schema == schema2


@pytest.mark.parametrize(
    "data",
    [SIMPLE_DATA],
)
def test_join_table_itself(data):
    ds = PostgresQLDataService.instance()
    PostgresQLDataService.add_test_dataset(ds, "l", data["left"], DefaultStandardsContext())

    schema = SqlJoinMerge.perform_join(
        ds.pgi, ds.pgi.schema.get_table("l"), ds.pgi.schema.get_table("l"), ["key"], ["key"]
    )
    assert schema.has_column("key")
    assert schema.has_column("name")
    assert schema.has_column("l.name")


def test_source_row_number_preserved_through_join():
    ds = PostgresQLDataService.instance()
    sv_data = {
        "STUDYID": ["STUDY1"] * 20,
        "USUBJID": ["1201001"] * 20,
        "SVSTDTC": [
            "2018-08-13",
            "2018-08-14",
            "2018-08-15",
            "2018-08-16",
            "2018-08-17",
            "2018-08-18",
            "2018-08-19",
            "2018-08-20",
            "2018-08-21",
            "2018-08-22",
            "2018-08-23",
            "2018-08-24",
            "2018-08-25",
            "2018-08-26",
            "2018-08-27",
            "2018-08-28",
            "2018-08-29",
            "2018-08-30",
            "2018-08-31",
            "2018-09-01",
        ],
        "EPOCH": ["SCREENING"] * 20,
    }
    se_data = {
        "STUDYID": ["STUDY1"],
        "USUBJID": ["1201001"],
        "SESTDTC": ["2018-08-13"],
        "SEENDTC": ["2018-08-19"],
        "EPOCH": ["TREATMENT"],
    }
    sv_schema = PostgresQLDataService.add_test_dataset(ds, "sv", sv_data, DefaultStandardsContext())
    se_schema = PostgresQLDataService.add_test_dataset(ds, "se", se_data, DefaultStandardsContext())

    result = SqlJoinMerge.perform_join(
        pgi=ds.pgi, left=sv_schema, right=se_schema, pivot_left=["USUBJID"], pivot_right=["USUBJID"], type="LEFT"
    )

    ds.pgi.execute_sql(
        f"""
            SELECT {SOURCE_ROW_NUMBER}, epoch, {result.get_column_hash('se.epoch')} as se_epoch
            FROM {result.hash}
            WHERE epoch != {result.get_column_hash('se.epoch')}
            ORDER BY {SOURCE_ROW_NUMBER}
        """
    )
    errors = ds.pgi.fetch_all()
    assert len(errors) > 0
    first_error_row = errors[0][SOURCE_ROW_NUMBER]
    assert first_error_row == 1, f"Expected row 1, got row {first_error_row}"


def test_join_mismatched_types_with_scientific_notation():
    """Test that join correctly handles scientific notation"""
    ds = PostgresQLDataService.instance()
    left_data = {"KEY": ["1000000000000000", "1E5", "3"], "NAME": ["Big", "Sci", "NoMatch"]}
    right_data = {"KEY": [1000000000000000, 100000, 999], "AGE": [10, 20, 30]}

    left_schema = PostgresQLDataService.add_test_dataset(ds, "l", left_data, DefaultStandardsContext())
    right_schema = PostgresQLDataService.add_test_dataset(ds, "r", right_data, DefaultStandardsContext())
    assert left_schema.get_column("key").type == "Char"
    assert right_schema.get_column("key").type == "Num"

    result = SqlJoinMerge.perform_join(
        pgi=ds.pgi, left=left_schema, right=right_schema, pivot_left=["KEY"], pivot_right=["KEY"], type="LEFT"
    )

    age_col = result.get_column_hash("age")
    ds.pgi.execute_sql(f"SELECT name, {age_col} as age FROM {result.hash} ORDER BY name")
    results = {r["name"]: r["age"] for r in ds.pgi.fetch_all()}

    assert results["Big"] == 10
    assert results["Sci"] == 20
    assert results["NoMatch"] is None


def test_full_outer_join_on_a_text_key_and_a_numeric_key():
    """Postgres runs a FULL JOIN only on a hashable or mergeable condition, so the key comparison must be one."""
    ds = PostgresQLDataService.instance()
    left_schema = PostgresQLDataService.add_test_dataset(
        ds, "l", {"KEY": ["1E5", "A"], "NAME": ["Sci", "Text"]}, DefaultStandardsContext()
    )
    right_schema = PostgresQLDataService.add_test_dataset(
        ds, "r", {"KEY": [100000, 7], "AGE": [20, 30]}, DefaultStandardsContext()
    )
    assert (left_schema.get_column("key").type, right_schema.get_column("key").type) == ("Char", "Num")

    result = SqlJoinMerge.perform_join(
        pgi=ds.pgi, left=left_schema, right=right_schema, pivot_left=["KEY"], pivot_right=["KEY"], type="FULL OUTER"
    )

    ds.pgi.execute_sql(f"SELECT name, {result.get_column_hash('age')}::int AS age FROM {result.hash} ORDER BY name")
    assert [(row["name"], row["age"]) for row in ds.pgi.fetch_all()] == [("Sci", 20), ("Text", None), (None, 30)]


@pytest.mark.parametrize(
    "left, right, expected",
    [
        ("1", "1", True),
        ("1", "1.0", True),
        ("1.50", " 1.5", True),
        ("1E5", "100000", True),
        ("15E-1", "1.5", True),
        ("-0", "0", True),
        ("01", "1", True),
        ("1", "1a", False),
        ("abc", "abc", True),
        ("abc", "ABC", False),
        (" 1x", "1x", False),
        ("1", None, None),
        (None, None, None),
    ],
)
def test_numeric_aware_equals_sql(left, right, expected):
    """Numerically equal when both sides parse as numbers, plain text equality otherwise."""
    pgi = PostgresQLDataService.instance().pgi
    pgi.execute_sql(
        f"SELECT {numeric_aware_equals_sql('l', 'r')} AS equal FROM (VALUES (%s::text, %s::text)) AS v(l, r)",
        (left, right),
    )
    assert pgi.fetch_all()[0]["equal"] is expected


def _relkind(ds, table_hash):
    ds.pgi.execute_sql(f"SELECT relkind FROM pg_class WHERE relname = '{table_hash}'")
    return ds.pgi.fetch_one()["relkind"]


def _rows(ds, schema):
    age = schema.get_column_hash("age")
    ds.pgi.execute_sql(f"SELECT key::int, name, {age}::int AS age FROM {schema.hash} ORDER BY id")
    return ds.pgi.fetch_all()


def test_join_is_a_view_until_reused():
    ds = PostgresQLDataService.instance()
    left = PostgresQLDataService.add_test_dataset(ds, "l", SIMPLE_DATA["left"], DefaultStandardsContext())
    right = PostgresQLDataService.add_test_dataset(ds, "r", SIMPLE_DATA["right"], DefaultStandardsContext())

    schema = SqlJoinMerge.perform_join(ds.pgi, left, right, ["key"], ["key"], "LEFT")
    view_hash = schema.hash
    assert _relkind(ds, view_hash) == "v"
    expected = _rows(ds, schema)

    reused = SqlJoinMerge.perform_join(ds.pgi, left, right, ["key"], ["key"], "LEFT")
    assert reused is schema
    assert schema.hash != view_hash
    assert _relkind(ds, schema.hash) == "r"
    assert _rows(ds, schema) == expected

    ds.pgi.execute_sql(f"SELECT COUNT(*) AS n FROM {view_hash}")
    assert ds.pgi.fetch_one()["n"] == len(expected)

    assert SqlJoinMerge.perform_join(ds.pgi, left, right, ["key"], ["key"], "LEFT").hash == schema.hash


def test_join_with_right_source_is_stored_straight_away():
    ds = PostgresQLDataService.instance()
    left = PostgresQLDataService.add_test_dataset(ds, "l", SIMPLE_DATA["left"], DefaultStandardsContext())
    right = PostgresQLDataService.add_test_dataset(ds, "r", SIMPLE_DATA["right"], DefaultStandardsContext())
    right_source = f"(SELECT * FROM {right.hash})"

    schema = SqlJoinMerge.perform_join(ds.pgi, left, right, ["key"], ["key"], "LEFT", right_source=right_source)
    stored_hash = schema.hash
    assert _relkind(ds, stored_hash) == "r"

    SqlJoinMerge.perform_join(ds.pgi, left, right, ["key"], ["key"], "LEFT", right_source=right_source)
    assert schema.hash == stored_hash


def test_one_to_many_rows_follow_right_row_order():
    ds = PostgresQLDataService.instance()
    context = DefaultStandardsContext()
    left = PostgresQLDataService.add_test_dataset(ds, "l", {"key": [1, 2], "name": ["Alice", "Bob"]}, context)
    right = PostgresQLDataService.add_test_dataset(ds, "r", {"key": [2, 1, 1, 1], "age": [5, 30, 20, 10]}, context)

    schema = SqlJoinMerge.perform_join(ds.pgi, left, right, ["key"], ["key"], "LEFT")

    assert _rows(ds, schema) == [
        {"key": 1, "name": "Alice", "age": 30},
        {"key": 1, "name": "Alice", "age": 20},
        {"key": 1, "name": "Alice", "age": 10},
        {"key": 2, "name": "Bob", "age": 5},
    ]


def test_unique_right_joins_first_right_row_per_key():
    ds = PostgresQLDataService.instance()
    context = DefaultStandardsContext()
    left = PostgresQLDataService.add_test_dataset(ds, "l", {"key": [1, 2], "name": ["Alice", "Bob"]}, context)
    right = PostgresQLDataService.add_test_dataset(ds, "r", {"key": [2, 1, 1, 1], "age": [5, 30, 20, 10]}, context)

    schema = SqlJoinMerge.perform_join(ds.pgi, left, right, ["key"], ["key"], "LEFT", unique_right=True)

    assert _relkind(ds, schema.hash) == "v"
    assert _rows(ds, schema) == [
        {"key": 1, "name": "Alice", "age": 30},
        {"key": 2, "name": "Bob", "age": 5},
    ]
    assert SqlJoinMerge.perform_join(ds.pgi, left, right, ["key"], ["key"], "LEFT").name != schema.name


def _merge_dm(ds, context, original, match_key=("USUBJID",)):
    name = context.perform_merge(
        data_service=ds,
        original=original,
        dataset_metadata=ds.get_dataset_metadata(original),
        merge_spec={"domain_name": "DM", "match_key": list(match_key)},
        rule={},
    )
    schema = ds.pgi.schema.get_table(name)
    rfstdtc = schema.get_column_hash("dm.rfstdtc")
    ds.pgi.execute_sql(f"SELECT {SOURCE_ROW_NUMBER} AS row, {rfstdtc} AS rfstdtc FROM {schema.hash} ORDER BY id")
    return [(row["row"], row["rfstdtc"]) for row in ds.pgi.fetch_all()]


def test_dm_merge_with_duplicated_usubjid_keeps_one_row_per_record(sdtm_standards_context):
    ds = PostgresQLDataService.instance()
    dm = {"USUBJID": ["U1", "U2", "U1"], "RFSTDTC": ["2022-03-20", "2022-04-01", "2022-05-01"]}
    cm = {"USUBJID": ["U1", "U2", "U1"], "CMSTDTC": ["2022-03-21", "2022-04-02", "2022-03-25"]}
    PostgresQLDataService.add_test_dataset(ds, "dm", dm, sdtm_standards_context)
    PostgresQLDataService.add_test_dataset(ds, "cm", cm, sdtm_standards_context)

    assert _merge_dm(ds, sdtm_standards_context, "cm") == [(1, "2022-03-20"), (2, "2022-04-01"), (3, "2022-03-20")]
    assert _merge_dm(ds, sdtm_standards_context, "dm") == [(1, "2022-03-20"), (2, "2022-04-01"), (3, "2022-03-20")]


def test_one_to_many_merge_other_than_dm_keeps_every_pair(sdtm_standards_context):
    ds = PostgresQLDataService.instance()
    PostgresQLDataService.add_test_dataset(
        ds, "ae", {"USUBJID": ["U1"], "AETERM": ["Headache"]}, sdtm_standards_context
    )
    PostgresQLDataService.add_test_dataset(
        ds, "ex", {"USUBJID": ["U1", "U1"], "EXSTDTC": ["2022-01-01", "2022-02-01"]}, sdtm_standards_context
    )

    name = sdtm_standards_context.perform_merge(
        data_service=ds,
        original="ae",
        dataset_metadata=ds.get_dataset_metadata("ae"),
        merge_spec={"domain_name": "EX", "match_key": ["USUBJID"]},
        rule={},
    )

    ds.pgi.execute_sql(f"SELECT COUNT(*) AS n FROM {ds.pgi.schema.get_table(name).hash}")
    assert ds.pgi.fetch_one()["n"] == 2
