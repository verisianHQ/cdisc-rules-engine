from .base_sql_operator import BaseSqlOperator


WHODRUG_RELEASE_DATES = {}
MEDDRA_RELEASE_DATES = {
    "29.1": "2026-09-01",
    "29.0": "2026-03-01",
    "28.1": "2025-09-01",
    "28.0": "2025-03-01",
    "27.1": "2024-09-01",
    "27.0": "2024-03-01",
    "26.1": "2023-09-01",
    "26.0": "2023-03-01",
    "25.1": "2022-09-01",
    "25.0": "2022-03-01",
    "24.1": "2021-09-01",
    "24.0": "2021-03-01",
    "23.1": "2020-09-01",
    "23.0": "2020-03-01",
    "22.1": "2019-09-01",
    "22.0": "2019-03-01",
    "21.1": "2018-09-01",
    "21.0": "2018-03-01",
    "20.1": "2017-09-01",
    "20.0": "2017-03-01",
    "19.1": "2016-09-01",
    "19.0": "2016-03-01",
    "18.1": "2015-09-01",
    "18.0": "2015-03-01",
}
MEDRT_RELEASE_DATES = {}
LOINC_RELEASE_DATES = {}
SNOMED_RELEASE_DATES = {}
UNII_RELEASE_DATES = {}

EXDICT_MAPPINGS = {
    "meddra": MEDDRA_RELEASE_DATES,
    "whodrug": WHODRUG_RELEASE_DATES,
    "medrt": MEDRT_RELEASE_DATES,
    "loinc": LOINC_RELEASE_DATES,
    "snomed": SNOMED_RELEASE_DATES,
    "unii": UNII_RELEASE_DATES,
}

ISO_DATE_PREFIX_PATTERN = r"^\d{4}(-\d{2}(-\d{2})?)?"
DOTTED_VERSION_PATTERN = r"^\d+(\.\d+)*$"


class IsLatestAvailableExDictVersionOperator(BaseSqlOperator):
    """
    True when the version is the latest one released on or before the target date, or a later one.
    A partial date counts as its earliest day. Dates the release table can't place pass.
    """

    def execute_operator(self, other_value):

        target = self.replace_prefix(other_value.get("target"))
        version = other_value.get("version")
        value_is_literal = other_value.get("value_is_literal", False)

        version_sql = None

        if not value_is_literal:
            if version in self.operation_variables:
                version_sql = self._process_constant_operation_variable(version)
            elif self._exists(version):
                version_sql = self.replace_prefix(version.lower())
        else:
            version_sql = self._handle_string_constant(version, lowercase=False)

        external_dictionary_type = other_value.get("external_dictionary_type")

        version_mapping = EXDICT_MAPPINGS.get(external_dictionary_type.lower())
        if not version_mapping:
            raise Exception(f"Unsupported external dictionary type: {external_dictionary_type}")

        date_sql = f'LEFT(TRIM(CAST({self._column_sql(target, alias=False)} AS TEXT)), 10) COLLATE "C"'
        # A partial date is padded to its earliest day: 2020 -> 2020-01-01, 2020-03 -> 2020-03-01
        target_date_sql = f"({date_sql} || RIGHT('-01-01', 10 - LENGTH({date_sql})))"

        sorted_versions = sorted(version_mapping.items(), key=lambda x: x[1], reverse=True)

        effective_version_sql = f"CASE WHEN NOT ({date_sql} ~ '{ISO_DATE_PREFIX_PATTERN}') THEN NULL"
        for ver, release_date in sorted_versions:
            effective_version_sql += f" WHEN {target_date_sql} >= '{release_date}' THEN '{ver}'"
        effective_version_sql += " ELSE NULL END"

        def sql():
            return f"""(
                SELECT CASE
                    WHEN e.v IS NULL THEN TRUE
                    WHEN d.v ~ '{DOTTED_VERSION_PATTERN}'
                        THEN string_to_array(d.v, '.')::int[] >= string_to_array(e.v, '.')::int[]
                    ELSE d.v = e.v
                END
                FROM (SELECT TRIM(CAST({version_sql} AS TEXT)) AS v) d, (SELECT {effective_version_sql} AS v) e
            )"""

        return self._do_check_operator(sql)
