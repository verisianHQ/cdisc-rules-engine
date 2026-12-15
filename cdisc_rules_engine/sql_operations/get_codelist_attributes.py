from typing import List, Optional, Tuple

from cdisc_rules_engine.data_service.util import quote_literal_sql
from cdisc_rules_engine.enums.static_tables import StaticTables
from cdisc_rules_engine.models.sql_operation_result import SqlOperationResult
from cdisc_rules_engine.sql_operations.sql_base_operation import SqlBaseOperation

_COLUMN_MAP = {
    "Standard Type": "standard_type",
    "Version Date": "version_date",
    "Term CCODE": "item_code",
    "Codelist Code": "codelist_code",
    "Extensible": "extensible",
    "Codelist Name": "name",
    "Term Signification": "value",
    "Synonyms": "synonym",
    "Definition": "definition",
    "Term": "term",
    "Standard and Date": "standard_and_date",
}


def ct_versions_clause(ct_versions, std_type_col: str, version_date_col: str) -> Optional[str]:
    """
    Restricts codelist rows to the given CT packages (e.g. "sdtmct-2024-03-29", or a bare version date).
    None when no packages are given, i.e. every loaded package is in use.
    """
    ct_list = sorted(ct_versions) if isinstance(ct_versions, (list, set)) else [ct_versions]
    or_conditions = []
    for ct in ct_list:
        if not isinstance(ct, str):
            continue
        ct_type, version = ct.split("ct-", 1) if "ct-" in ct else (None, ct)
        and_conditions = []
        if ct_type:
            and_conditions.append(f"{std_type_col} = '{ct_type}'")
        if version:
            and_conditions.append(f"{version_date_col} = '{version}'")
        if and_conditions:
            or_conditions.append(f"({' AND '.join(and_conditions)})")
    return f"({' OR '.join(or_conditions)})" if or_conditions else None


class SqlGetCodelistAttributesOperation(SqlBaseOperation):
    """
    Retrieves a list of codelist attributes (e.g. Term CCODEs) for a specific
    standard version defined in a dataset column.
    """

    def _execute_operation(self):
        ct_table = StaticTables.IG_CODELIST_TABLE_NAME.value
        attribute = self.params.ct_attribute

        raw_col = self.data_service.pgi.schema.get_column_hash(ct_table, _COLUMN_MAP.get(attribute, "item_code"))

        if attribute == "Synonyms":
            select_col_sql = f"TRIM(UNNEST(STRING_TO_ARRAY({raw_col}, ';')))"
        else:
            select_col_sql = raw_col

        version_date_col_sql = self.data_service.pgi.schema.get_column_hash(ct_table, "version_date")
        std_type_col_sql = self.data_service.pgi.schema.get_column_hash(ct_table, "standard_type")

        version_clauses, params = self._ct_version_filter(std_type_col_sql, version_date_col_sql)

        where_clauses = []
        conditions = self.params.ct_conditions
        if conditions:
            for condition in conditions:
                for k, v in condition.items():
                    column_sql = self.data_service.pgi.schema.get_column_hash(ct_table, self._condition_column(k))
                    if v is None:
                        where_clauses.append(f"{column_sql} IS NULL")
                    else:
                        escaped_value = str(v).replace("'", "''")
                        where_clauses.append(f"{column_sql} = '{escaped_value}'")

        query = " UNION ALL ".join(
            self._distinct_query(select_col_sql, ct_table, [version_clause, *where_clauses])
            for version_clause in version_clauses or [None]
        )

        if params:
            return SqlOperationResult(query=query, type="collection", subtype="Char", params=params)
        return SqlOperationResult(query=self._values_query(query), type="collection", subtype="Char")

    def _values_query(self, query: str) -> str:
        self.data_service.pgi.execute_sql(query)
        values = [row["value"] for row in self.data_service.pgi.fetch_all()]
        if not values:
            return self._empty_result_set_query()
        rows = ", ".join("(NULL)" if value is None else f"({quote_literal_sql(value)})" for value in values)
        return f"SELECT value FROM (VALUES {rows}) AS t(value)"

    @staticmethod
    def _distinct_query(select_col_sql: str, ct_table: str, where_clauses: List[Optional[str]]) -> str:
        clauses = [clause for clause in where_clauses if clause]
        query = f"SELECT DISTINCT {select_col_sql} AS value FROM {ct_table}"
        return f"{query} WHERE {' AND '.join(clauses)}" if clauses else query

    @staticmethod
    def _condition_column(attribute: str) -> str:
        """
        Maps a ct_conditions attribute (e.g. "Codelist Code") to its column. The CLI's rule loader
        replaces spaces in rule keys with underscores, so "Codelist_Code" is accepted too.
        """
        column = _COLUMN_MAP.get(attribute) or _COLUMN_MAP.get(str(attribute).replace("_", " "))
        if not column:
            raise ValueError(
                f"Unknown ct_conditions attribute '{attribute}'. Expected one of: {', '.join(_COLUMN_MAP)}"
            )
        return column

    def _ct_version_filter(self, std_type_col: str, version_date_col: str) -> Tuple[List[str], dict]:
        """
        Builds the WHERE clauses restricting codelist rows to the CT version(s) in use, as alternatives
        of which at most one holds for a record, plus any query params they need. CT version precedence:
        - the version in an operation-referenced column (e.g. TSVCDVER), where populated with a loaded CT package
        - the provided codelists (Library sheet / -ct), or else a literal version given in the operation
        - otherwise all loaded CT packages
        """
        ct_version_column = self._ct_version_column()
        fallback_versions = self.data_service.provided_codelists or (
            None if ct_version_column else self.params.ct_version
        )
        version_clauses = self._version_clauses(ct_version_column, fallback_versions, std_type_col, version_date_col)
        params = {"$ct_version": ct_version_column} if ct_version_column else {}
        return version_clauses, params

    def _ct_version_column(self) -> Optional[str]:
        ct_version = self.params.ct_version
        if not ct_version or not isinstance(ct_version, str) or not self.params.table:
            return None
        if not self.data_service.pgi.schema.column_exists(self.params.table, ct_version):
            return None
        return ct_version

    def _version_clauses(
        self,
        ct_version_column: Optional[str],
        fallback_versions,
        std_type_col: str,
        version_date_col: str,
    ) -> List[str]:
        fallback_clause = ct_versions_clause(fallback_versions, std_type_col, version_date_col)
        if not ct_version_column:
            return [fallback_clause] if fallback_clause else []
        record_version = "TRIM(CAST($ct_version AS TEXT))"
        record_clause = f"{version_date_col} = {record_version}"
        if not fallback_clause:
            return [record_clause]
        # empty record versions, or naming packages missing from the cache, fall back to the provided codelists
        ct_table = StaticTables.IG_CODELIST_TABLE_NAME.value
        loaded_col = self.data_service.pgi.schema.get_column_hash(ct_table, "version_date")
        self.data_service.pgi.execute_sql(
            f"SELECT DISTINCT {loaded_col} AS version FROM {ct_table} WHERE {loaded_col} IS NOT NULL"
        )
        loaded_versions = sorted(row["version"] for row in self.data_service.pgi.fetch_all())
        if not loaded_versions:
            return [fallback_clause]
        known_version = f"{record_version} IN ({', '.join(repr(version) for version in loaded_versions)})"
        return [
            f"({known_version} AND {record_clause})",
            f"(NOT COALESCE({known_version}, FALSE) AND {fallback_clause})",
        ]
