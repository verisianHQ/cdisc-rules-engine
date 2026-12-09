from typing import List, Literal, Optional, Tuple

from cdisc_rules_engine.data_service.sql_interface import PostgresQLInterface
from cdisc_rules_engine.data_service.util import numeric_aware_equals_sql
from cdisc_rules_engine.exceptions.custom_exceptions import ColumnNotFoundError, InvalidMatchKeyError
from cdisc_rules_engine.models.sql.column_schema import SqlColumnSchema
from cdisc_rules_engine.models.sql.table_schema import SqlTableSchema


def missing_match_key_error(pgi: PostgresQLInterface, key: str, table: SqlTableSchema) -> Exception:
    if any(schema.source == "data" and schema.has_column(key) for _, schema in pgi.schema.get_tables()):
        return ColumnNotFoundError(key.upper(), table.dataset_name)
    return InvalidMatchKeyError(f"Match key {key.upper()} is not a variable in any dataset in the study")


class SqlJoinMerge:
    @staticmethod
    def perform_join(
        pgi: PostgresQLInterface,
        left: SqlTableSchema,
        right: SqlTableSchema,
        pivot_left: list[str],
        pivot_right: list[str],
        type: Literal["INNER", "LEFT", "RIGHT", "FULL OUTER"] = "INNER",
        extra_conditions: Optional[List[str]] = None,
        right_source: Optional[str] = None,
        unique_right: bool = False,
    ) -> SqlTableSchema:
        """
        Perform a join operation on two SQL table schemas.

        The output table will have all of the columns from the left table as before.
        All of the columns of the right table will be present under the name `<right>.<column_name>` (e.g. DM.ABC).
        Any columns from the right table which aren't present in the left table will also be aliased,
        so they will be available as `<column_name>` (e.g. ABC).

        `extra_conditions` allows callers to AND arbitrary raw SQL fragments (e.g. a dynamic
        IDVAR/IDVARVAL match) onto the join condition, in addition to the pivot column equalities.
        `right_source` is sql read in place of the right table (e.g. a subquery adding key columns);
        it must expose all of the right table's columns.
        `unique_right` joins only the first right row (by id) of each pivot key.

        Example:
        Table A: USUBJID, AGE
        Table B: USUBJID, NAME, AGE
        Result: USUBJID, AGE, B.NAME, B.AGE, NAME (aliased from B.AGE)
        """
        if len(pivot_left) != len(pivot_right):
            raise ValueError("Pivot columns must have the same length.")

        # Ensure everything is lowercase for consistency
        pivot_left = [col.lower() for col in pivot_left]
        pivot_right = [col.lower() for col in pivot_right]

        join_conditions = SqlJoinMerge._pivot_conditions(pgi, left, right, pivot_left, pivot_right)
        if extra_conditions:
            join_conditions.extend(extra_conditions)

        name = f"{left.name}_{type}_{right.name}_ON_{'_'.join(join_conditions)}"
        if right_source:
            name += f"_FROM_{right_source}"
        right_sql = right_source or right.hash
        if unique_right:
            name += "_UNIQUE_RIGHT"
            keys = ", ".join(f"u.{right.get_column_hash(column)}" for column in pivot_right)
            right_sql = f"(SELECT DISTINCT ON ({keys}) * FROM {right_sql} u ORDER BY {keys}, u.id)"
        stored_hash = SqlTableSchema.derived(f"{name}_stored", pgi).hash

        existing = pgi.schema.get_table(name)
        if existing is not None:
            if existing.hash != stored_hash:
                view_hash = existing.hash
                SqlJoinMerge._store(pgi, existing, f"SELECT * FROM {view_hash}", stored_hash)
                # anything already built on the view reads the table from now on
                pgi.execute_sql(f"CREATE OR REPLACE VIEW {view_hash} AS SELECT * FROM {stored_hash}")
            return existing

        # Build the new schema
        schema, left_columns, right_columns = SqlJoinMerge._join_schemas(
            name=name,
            left=left,
            right=right,
            pivot_left=pivot_left,
            pivot_right=pivot_right,
            pgi=pgi,
        )

        if len(right_columns) == 0:
            raise ValueError("No columns to join from the right table.")

        selected_left_columns = [f"l.{old_hash} AS {new_hash}" for old_hash, new_hash in left_columns]
        selected_right_columns = [f"r.{old_hash} AS {new_hash}" for old_hash, new_hash in right_columns]

        join_condition = " AND ".join(join_conditions)
        body = f"""
            SELECT
                row_number() OVER (ORDER BY l.source_row_number, l.id, r.source_row_number, r.id) AS id,
                {', '.join(selected_left_columns + selected_right_columns)}
            FROM {left.hash} l
            {type} JOIN {right_sql} r ON {join_condition}
        """

        if right_source:
            SqlJoinMerge._store(pgi, schema, body, stored_hash)
        else:
            pgi.execute_sql(f"CREATE OR REPLACE VIEW {schema.hash} AS {body}")
        pgi.schema.add_table(schema)

        return schema

    @staticmethod
    def _store(pgi: PostgresQLInterface, schema: SqlTableSchema, body: str, table_hash: str) -> None:
        pgi.execute_sql(f"CREATE UNLOGGED TABLE {table_hash} AS {body}")
        pgi.execute_sql(f"ANALYZE {table_hash}")
        schema.hash = table_hash

    @staticmethod
    def _pivot_conditions(
        pgi: PostgresQLInterface,
        left: SqlTableSchema,
        right: SqlTableSchema,
        pivot_left: list[str],
        pivot_right: list[str],
    ) -> List[str]:
        join_conditions = []
        for l_var, r_var in zip(pivot_left, pivot_right):
            left_column = left.get_column(l_var)
            right_column = right.get_column(r_var)
            if left_column is None:
                raise missing_match_key_error(pgi, l_var, left)
            if right_column is None:
                raise missing_match_key_error(pgi, r_var, right)
            if left_column.type == right_column.type:
                join_conditions.append(f"l.{left_column.hash} = r.{right_column.hash}")
            else:
                join_conditions.append(numeric_aware_equals_sql(f"l.{left_column.hash}", f"r.{right_column.hash}"))
        return join_conditions

    @staticmethod
    def _join_schemas(
        name: str,
        left: SqlTableSchema,
        right: SqlTableSchema,
        pivot_left: list[str],
        pivot_right: list[str],
        pgi: PostgresQLInterface,
    ) -> Tuple[SqlTableSchema, List[Tuple[str, str]], List[Tuple[str, str]]]:
        """Join two SQL table schemas based on specified pivot columns."""
        if len(pivot_left) != len(pivot_right):
            raise ValueError("Pivot columns must have the same length.")

        joined_schema = SqlTableSchema.derived(name, pgi)
        left_output_columns = []
        right_output_columns = []

        # Add all of the left table's columns (including source_row_number)
        for name, column in left.get_columns():
            if name == "id" or column.origin != "data":
                continue
            # Skip aliases to avoid duplicate column hashes in SELECT
            if not column.alias:
                left_output_columns.append((column.hash, column.hash))
            joined_schema.add_column(column)

        # Add all of the non-pivot columns from the left table
        for name, column in right.get_columns():
            if name == "id" or column.origin != "data":
                continue
            if name in pivot_right:
                continue

            new_column_name = f"{right.name}.{name}"
            if joined_schema.has_column(new_column_name):
                # Skipping duplicated column
                continue

            # Add the main column schema
            new_col_schema = SqlColumnSchema.generated(column=new_column_name, type=column.type)
            joined_schema.add_column(new_col_schema)
            right_output_columns.append((column.hash, new_col_schema.hash))

            # Alias the shortened column name
            if not joined_schema.has_column(name):
                joined_schema.add_column(SqlColumnSchema.alias(name, new_col_schema))

        return joined_schema, left_output_columns, right_output_columns
