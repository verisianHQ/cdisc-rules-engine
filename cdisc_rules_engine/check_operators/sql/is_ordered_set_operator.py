from .base_sql_operator import BaseSqlOperator

OUT_OF_ORDER = r"""(sub.prev IS NOT NULL AND sub.curr IS NOT NULL AND (
    CASE
        WHEN CAST(sub.prev AS TEXT) ~ '^[0-9]+(\.[0-9]+)?$'
        AND CAST(sub.curr AS TEXT) ~ '^[0-9]+(\.[0-9]+)?$'
        THEN CAST(sub.prev AS NUMERIC) > CAST(sub.curr AS NUMERIC)
        ELSE CAST(sub.prev AS TEXT) > CAST(sub.curr AS TEXT)
    END
))"""


class IsOrderedSetOperator(BaseSqlOperator):
    """
    True if the dataset rows are in ascending order of the values within `name`, grouped by the values within `value`.
    """

    def __init__(self, data, invert=False):
        super().__init__(data)
        self.invert = invert

    def execute_operator(self, other_value):
        name = self.replace_prefix(other_value.get("target"))
        values = other_value.get("comparator")
        value_is_literal = other_value.get("value_is_literal", False)

        if not isinstance(values, list):
            values = [values]

        if not value_is_literal:
            values = [self.replace_prefix(value) for value in values]

        def group_values(alias: bool) -> list:
            if value_is_literal:
                return [self._constant_sql(value) for value in values]
            return [self._column_sql(value, alias=alias) for value in values]

        target = self._column_sql(name, alias=False)
        groups = group_values(alias=False)
        keys = ", ".join(f"g{index}" for index in range(len(groups)))
        selected_groups = ", ".join(f"{group} AS g{index}" for index, group in enumerate(groups))
        unordered_groups = (
            f"SELECT {keys}, TRUE AS found FROM ("
            f"SELECT {selected_groups}, {target} AS curr, "
            f"LAG({target}) OVER (PARTITION BY {', '.join(groups)} ORDER BY id) AS prev "
            f"FROM {self._table_sql()}) sub WHERE {OUT_OF_ORDER} GROUP BY {keys}"
        )

        def row_in_group(alias: str) -> str:
            return " AND ".join(
                f"({alias}.g{index} IS NULL) = ({row} IS NULL) AND "
                f"COALESCE(CAST({alias}.g{index} AS TEXT), '') = COALESCE(CAST({row} AS TEXT), '')"
                for index, row in enumerate(group_values(alias=True))
            )

        unordered = self._join_derived(unordered_groups, row_in_group)
        in_unordered_group = f"{unordered}.found IS {'NOT ' if self.invert else ''}NULL"
        return self._do_check_operator(lambda: f"(NOT {self._is_empty_sql(name)} AND {in_unordered_group})")
