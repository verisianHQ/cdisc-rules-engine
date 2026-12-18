from cdisc_rules_engine.data_service.util import (
    float_tolerant_numeric_sql,
    numeric_aware_equals_sql,
    quote_literal_sql,
)

from .base_sql_operator import CHECK_OPERATOR_TABLE_ALIAS, BaseSqlOperator


class EqualToOperator(BaseSqlOperator):
    """
    Operator for equality comparisons.

    Equality checks work slightly differently for clinical datasets.
    See truth table below:
    Operator       --A         --B         Outcome
    equal_to       "" or null  "" or null  False
    equal_to       "" or null  Populated   False
    equal_to       Populated   "" or null  False
    equal_to       Populated   Populated   A == B
    not_equal_to   "" or null  "" or null  False
    not_equal_to   "" or null  Populated   True
    not_equal_to   Populated   "" or null  True
    not_equal_to   Populated   Populated   A != B
    """

    def __init__(self, data, invert=False, case_insensitive=False):
        super().__init__(data)
        self.invert = invert
        self.case_insensitive = case_insensitive

    def execute_operator(self, other_value):
        target = self.replace_prefix(other_value.get("target"))
        value_is_literal = other_value.get("value_is_literal", False)
        value_is_reference = other_value.get("value_is_reference", False)
        type_insensitive = other_value.get("type_insensitive", False)
        comparator = other_value.get("comparator")

        if not value_is_literal:
            comparator = self.replace_prefix(comparator)

        if value_is_reference:
            if not self._exists(target):
                raise KeyError(f"Target column '{target}' not found in dataset")
            if not self._exists(comparator):
                raise KeyError(f"Comparator column '{comparator}' not found in dataset")

            return self._check_equality_reference(
                target,
                comparator,
                invert=self.invert,
                case_insensitive=self.case_insensitive,
                type_insensitive=type_insensitive,
            )

        return self._check_equality(
            target,
            comparator,
            invert=self.invert,
            case_insensitive=self.case_insensitive,
            type_insensitive=type_insensitive,
            value_is_literal=value_is_literal,
        )

    def _check_equality(
        self,
        original_target,
        original_comparator,
        invert: bool = False,
        value_is_literal: bool = False,
        case_insensitive: bool = False,
        type_insensitive=False,
    ):
        """
        Beware of empty values.
        See truth table above for details.
        """
        target = self._sql(original_target, lowercase=case_insensitive)
        comparator = self._sql(original_comparator, lowercase=case_insensitive, value_is_literal=value_is_literal)

        if type_insensitive == "numeric":
            target = float_tolerant_numeric_sql(target)
            comparator = float_tolerant_numeric_sql(comparator)
        elif type_insensitive:
            target = f"""CAST({target} AS TEXT)"""
            comparator = f"""CAST({comparator} AS TEXT)"""

        if original_target not in self.operation_variables and not self._exists(original_target):
            target = "NULL"

        def sql():
            if invert:
                return f"""CASE
                        WHEN {self._is_empty_sql(original_target)}
                            THEN NOT ({self._is_empty_sql(original_comparator)})
                        WHEN {self._is_empty_sql(original_comparator)}
                            THEN TRUE
                        ELSE {target} IS DISTINCT FROM {comparator}
                    END"""
            else:
                return f"""CASE
                        WHEN {self._is_empty_sql(original_target)}
                            THEN FALSE
                        WHEN {self._is_empty_sql(original_comparator)}
                            THEN FALSE
                        ELSE {target} IS NOT DISTINCT FROM {comparator}
                    END"""

        return self._do_check_operator(sql)

    def _check_equality_reference(
        self,
        original_target,
        pivot_column,
        invert: bool = False,
        case_insensitive: bool = False,
        type_insensitive=False,
    ):
        """
        Beware of empty values.
        See truth table above for details.

        This method implements equality testing by reference, ie you specifiy a pivot
        column, that column is then used to look up which other column to compare
        that row against. The way we handle that in SQL is by finding out all of the
        columns that could be referenced (the DISTINCT values of the pivot column),
        and then generating a CASE statement that checks each of those values.

        On a relational child merged onto its parents (CO, SUPP--, RELREC), the column a
        row names is read from the parent named by its RDOMAIN (e.g. QS.VISITNUM), not
        the bare name, which belongs to the child or to whichever parent was joined first.
        """
        target_col = self._column_sql(original_target, lowercase=case_insensitive, alias=True)
        branches = self._referenced_columns(self._column_sql(pivot_column))

        def equals_sql(c):
            if type_insensitive == "numeric":
                return f"{float_tolerant_numeric_sql(target_col)} = {float_tolerant_numeric_sql(c)}"
            if type_insensitive:
                return numeric_aware_equals_sql(target_col, c)
            return f"{target_col} = {c}"

        def single_comparison_sql(original_c):
            c = self._column_sql(original_c, lowercase=case_insensitive, alias=True)

            if invert:
                return f"""CASE
                        WHEN {self._is_empty_sql(original_target)}
                            THEN {self._is_empty_sql(original_c)}
                        WHEN {self._is_empty_sql(original_c)}
                            THEN TRUE
                        ELSE NOT ({equals_sql(c)})
                    END"""
            else:
                return f"""CASE
                        WHEN {self._is_empty_sql(original_target)}
                            THEN FALSE
                        WHEN {self._is_empty_sql(original_c)}
                            THEN FALSE
                        ELSE {equals_sql(c)}
                    END"""

        def sql():
            if not branches:
                return "FALSE"
            whens = " ".join(f"WHEN {condition} THEN ({single_comparison_sql(c)})" for condition, c in branches.items())
            return f"CASE {whens} ELSE FALSE END"

        return self._do_check_operator(sql)

    def _referenced_columns(self, pivot_col: str) -> dict:
        """The column each row's pivot value names, keyed by the condition selecting those rows, most specific first."""
        rdomain_col = self._column_sql("rdomain") if self._exists("rdomain") else None
        select = f"{pivot_col} AS col" + (f", {rdomain_col} AS rdomain" if rdomain_col else "")
        self.sql_data_service.pgi.execute_sql(
            f"SELECT DISTINCT {select} FROM {self._table_sql()} {CHECK_OPERATOR_TABLE_ALIAS};"
        )
        rows = [row for row in self.sql_data_service.pgi.fetch_all() if row["col"]]

        branches = {}
        for row in rows:
            column, rdomain = row["col"].lower(), (row.get("rdomain") or "").lower()
            if rdomain and self._exists(f"{rdomain}.{column}"):
                condition = (
                    f"LOWER({rdomain_col}) = {quote_literal_sql(rdomain)} "
                    f"AND LOWER({pivot_col}) = {quote_literal_sql(column)}"
                )
                branches[condition] = f"{rdomain}.{column}"
        for column in sorted({row["col"].lower() for row in rows}):
            if self._exists(column):
                branches[f"LOWER({pivot_col}) = {quote_literal_sql(column)}"] = column
        return branches
