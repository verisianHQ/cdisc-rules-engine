import pytest

from cdisc_rules_engine.check_operators.sql.base_sql_operator import BaseSqlOperator
from cdisc_rules_engine.compiler.compiler import RuleQueryCompiler, _realiases_source
from cdisc_rules_engine.constants.metadata_columns import TOTAL_COUNT_COLUMN
from cdisc_rules_engine.data_service.merges.join import SqlJoinMerge
from cdisc_rules_engine.data_service.postgresql_data_service import PostgresQLDataService
from cdisc_rules_engine.data_service.startup.populate_codelists import codelist_schema
from cdisc_rules_engine.enums.static_tables import StaticTables
from cdisc_rules_engine.models.dictionaries.dictionary_types import DictionaryTypes
from cdisc_rules_engine.models.rule_conditions.condition_composite_factory import ConditionCompositeFactory
from cdisc_rules_engine.models.sql_external_dictionaries_container import SqlExternalDictionariesContainer
from cdisc_rules_engine.sql_rules_engine import SQLRulesEngine
from cdisc_rules_engine.standards.default_standards_context import DefaultStandardsContext


def _visitdy_rule(**rule):
    return {
        "conditions": ConditionCompositeFactory.get_condition_composite(
            {"all": [{"operator": "not_equal_to", "value": {"target": "VISITDY", "comparator": "TV.VISITDY"}}]}
        ),
        "output_variables": ["VISITDY", "TV.VISITDY"],
        "sensitivity": "Record",
        **rule,
    }


def _datasets():
    ds = PostgresQLDataService.instance()
    ae = PostgresQLDataService.add_test_dataset(
        ds,
        "ae",
        {
            "STUDYID": ["S1", "S1", "S1"],
            "DOMAIN": ["AE", "AE", "AE"],
            "USUBJID": ["U1", "U2", "U3"],
            "VISITNUM": [1, 1, 2],
            "VISITDY": [1, 5, 8],
        },
        DefaultStandardsContext(),
    )
    tv = PostgresQLDataService.add_test_dataset(
        ds,
        "tv",
        {"STUDYID": ["S1", "S1", "S1"], "VISITNUM": [1, 1, 2], "ARMCD": ["A", "B", "A"], "VISITDY": [1, 3, 8]},
        DefaultStandardsContext(),
    )
    return ds, ae, tv


def _join(ds, ae, tv, join_type="INNER"):
    return SqlJoinMerge.perform_join(
        pgi=ds.pgi, left=ae, right=tv, pivot_left=["VISITNUM"], pivot_right=["VISITNUM"], type=join_type
    )


def _setup(join_type, **rule):
    ds, ae, tv = _datasets()
    joined = _join(ds, ae, tv, join_type)
    compiled = RuleQueryCompiler(_visitdy_rule(**rule), ds, ds.get_dataset_metadata("ae"), joined.name).compile()
    ds.pgi.execute_sql(compiled.sql)
    return joined, compiled, ds.pgi.fetch_all()


def test_inner_join_rule_reports_each_left_row_once():
    joined, compiled, rows = _setup("INNER")

    assert "EXISTS" in compiled.sql
    assert joined.hash not in compiled.sql
    tv_visitdy = joined.get_column_hash("TV.VISITDY")
    by_subject = {row[joined.get_column_hash("USUBJID")]: row for row in rows}
    assert sorted(by_subject) == ["U1", "U2"]
    assert by_subject["U1"][tv_visitdy] == 3
    assert by_subject["U2"][tv_visitdy] == 1
    assert all(row[TOTAL_COUNT_COLUMN] == 2 for row in rows)


def test_unqualified_left_columns_report_the_first_failing_right_values(monkeypatch):
    # left columns unqualified, right ones (TV.--) as co.<hash> so the rule still takes the EXISTS path
    column_sql = BaseSqlOperator._column_sql
    monkeypatch.setattr(
        BaseSqlOperator,
        "_column_sql",
        lambda self, column, **kwargs: column_sql(self, column, **kwargs | {"alias": "." in column}),
    )
    joined, compiled, rows = _setup("INNER")

    assert "EXISTS" in compiled.sql
    tv_visitdy = joined.get_column_hash("TV.VISITDY")
    by_subject = {row[joined.get_column_hash("USUBJID")]: row[tv_visitdy] for row in rows}
    assert by_subject == {"U1": 3, "U2": 1}


def test_dataset_rule_reports_the_first_failing_row_with_its_right_values():
    joined, compiled, rows = _setup("INNER", sensitivity="Dataset")

    assert "EXISTS" in compiled.sql
    usubjid, tv_visitdy = joined.get_column_hash("USUBJID"), joined.get_column_hash("TV.VISITDY")
    assert [(row[usubjid], row[tv_visitdy]) for row in rows] == [("U1", 3)]


def test_grouped_rule_reads_the_joined_rows():
    joined, compiled, rows = _setup("INNER", sensitivity="Group", grouping_variables=["USUBJID"])

    assert "EXISTS" not in compiled.sql
    assert sorted(row[joined.get_column_hash("USUBJID")] for row in rows) == ["U1", "U2"]


def _relkind(ds, table_hash):
    ds.pgi.execute_sql(f"SELECT relkind FROM pg_class WHERE relname = '{table_hash}'")
    return ds.pgi.fetch_one()["relkind"]


def test_reused_inner_join_stays_a_view():
    ds, ae, tv = _datasets()
    joined = _join(ds, ae, tv)
    view_hash = joined.hash

    assert _join(ds, ae, tv) is joined
    assert joined.hash == view_hash
    assert _relkind(ds, view_hash) == "v"


def test_an_inner_join_is_stored_once_a_second_rule_reads_its_rows():
    ds, ae, tv = _datasets()
    joined = _join(ds, ae, tv)
    view_hash = joined.hash
    engine = SQLRulesEngine(ds, DefaultStandardsContext())

    def run(**rule):
        results = engine.execute_rule(_visitdy_rule(**rule), ds.get_dataset_metadata("ae"), joined.name)
        return sorted(error["USUBJID"] for result in results for error in result["errors"])

    grouped = {"sensitivity": "Group", "grouping_variables": ["USUBJID"]}
    assert run() == run() == run(**grouped) == ["U1", "U2"]
    assert joined.hash == view_hash

    assert run(**grouped) == ["U1", "U2"]
    assert joined.hash != view_hash
    assert _relkind(ds, joined.hash) == "r"
    assert run(**grouped) == run() == ["U1", "U2"]

    compiled = RuleQueryCompiler(_visitdy_rule(), ds, ds.get_dataset_metadata("ae"), joined.name).compile()
    assert "EXISTS" in compiled.sql
    assert joined.hash not in compiled.sql


def test_left_join_rule_keeps_joined_rows():
    joined, compiled, rows = _setup("LEFT")

    assert "EXISTS" not in compiled.sql
    assert len(rows) == 3


def test_unique_right_join_only_checks_the_first_right_row():
    ds, ae, tv = _datasets()
    joined = SqlJoinMerge.perform_join(
        pgi=ds.pgi, left=ae, right=tv, pivot_left=["VISITNUM"], pivot_right=["VISITNUM"], unique_right=True
    )
    compiled = RuleQueryCompiler(_visitdy_rule(), ds, ds.get_dataset_metadata("ae"), joined.name).compile()
    ds.pgi.execute_sql(compiled.sql)

    assert [row[joined.get_column_hash("USUBJID")] for row in ds.pgi.fetch_all()] == ["U2"]


VALID = {
    "CODE": "A01AA",
    "DRUG": "DUMMYDRUGNAMEA",
    "LEVEL": "DUMMYALEVEL4",
    "CODELIST": "C66741",
    "STARTDT": "2025-11-02",
    "DICTVER": "28.1",
    "PIVOT": "DRUG",
}
INVALID = {
    "CODE": "X",
    "DRUG": "X",
    "LEVEL": "X",
    "CODELIST": "X",
    "STARTDT": "2026-03-01",
    "DICTVER": "20.0",
    "PIVOT": "DICTVER",
}


@pytest.mark.parametrize(
    "operator, value",
    [
        ("equal_to", {"target": "DRUG", "comparator": "PIVOT", "value_is_reference": True}),
        ("is_extensible_codelist_code", {"target": "CODELIST"}),
        ("is_valid_whodrug_code_reference", {"target": "CODE"}),
        ("is_valid_whodrug_term_reference", {"target": "DRUG"}),
        ("is_valid_whodrug_level_reference", {"target": "LEVEL"}),
        ("is_valid_whodrug_code_term_pair", {"target": "CODE", "comparator": "DRUG"}),
        (
            "is_latest_available_external_dictionary_version",
            {"target": "STARTDT", "version": "DICTVER", "external_dictionary_type": "meddra"},
        ),
    ],
)
@pytest.mark.parametrize("qualified", [True, False], ids=["co_qualified", "unqualified"])
def test_a_column_in_both_datasets_is_read_from_the_left_row(operator, value, qualified, monkeypatch):
    if not qualified:
        # an operator that leaves its column unqualified must still read the left row, not the right one
        column_sql = BaseSqlOperator._column_sql
        monkeypatch.setattr(
            BaseSqlOperator,
            "_column_sql",
            lambda self, column, **kwargs: column_sql(self, column, **kwargs | {"alias": False}),
        )

    ds = PostgresQLDataService.instance(
        external_dictionaries=SqlExternalDictionariesContainer(
            {DictionaryTypes.WHODRUG.value: "tests/resources/dictionaries/whodrug"}
        )
    )
    ds.pgi.create_table(codelist_schema())
    ds.pgi.insert_data(
        StaticTables.IG_CODELIST_TABLE_NAME.value,
        [{"standard_type": "sdtm", "version_date": "2024-03-29", "codelist_code": "C66741", "extensible": "Yes"}],
    )

    def add(name, rows, **columns):
        columns |= {"VISITNUM": [1, 2], **{column: [row[column] for row in rows] for column in VALID}}
        return PostgresQLDataService.add_test_dataset(ds, name, columns, DefaultStandardsContext())

    ae = add("ae", [VALID, INVALID], USUBJID=["U1", "U2"])
    joined = _join(ds, ae, add("tv", [INVALID, VALID]))
    rule = {
        "conditions": ConditionCompositeFactory.get_condition_composite(
            {"all": [{"operator": operator, "value": value}]}
        ),
        "output_variables": ["USUBJID"],
        "sensitivity": "Record",
    }
    compiled = RuleQueryCompiler(rule, ds, ds.get_dataset_metadata("ae"), joined.name).compile()
    ds.pgi.execute_sql(compiled.sql)

    assert "EXISTS (SELECT 1 FROM" in compiled.sql
    assert [row[joined.get_column_hash("USUBJID")] for row in ds.pgi.fetch_all()] == ["U1"]


@pytest.mark.parametrize(
    "where, realiased",
    [
        ("co.drug <> co.pivot", False),
        ("co.drug IN (SELECT co.drug FROM view AS co)", True),
        ("co.drug IN (SELECT co.drug FROM view co)", True),
        ("co.drug IN (SELECT co.drug FROM (SELECT * FROM view) co)", True),
        ("EXISTS (SELECT 1 FROM view v JOIN other CO ON CO.id = v.id)", True),
        ("co.drug IN (SELECT drug FROM view WHERE company = 'x')", False),
        ("LOWER(co.rdomain) = 'co' AND co.domain <> 'CO'", False),
        ("co.coval = 'it''s co'", False),
    ],
)
def test_a_check_aliasing_its_own_table_co_reads_the_joined_rows(where, realiased):
    assert _realiases_source(where) is realiased
