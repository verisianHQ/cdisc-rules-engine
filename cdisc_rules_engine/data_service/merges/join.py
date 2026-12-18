from dataclasses import dataclass
from typing import List, Literal, Optional, Tuple

from cdisc_rules_engine.constants.metadata_columns import SOURCE_ROW_NUMBER
from cdisc_rules_engine.data_service.sql_interface import PostgresQLInterface
from cdisc_rules_engine.data_service.util import numeric_aware_equals_sql
from cdisc_rules_engine.exceptions.custom_exceptions import ColumnNotFoundError, InvalidMatchKeyError
from cdisc_rules_engine.models.sql.column_schema import SqlColumnSchema
from cdisc_rules_engine.models.sql.table_schema import SqlTableSchema


# right_relation() column names a data column (a plain or hashed variable name) can never have
RIGHT_ID = "__right_id"
RIGHT_ORDER = "__right_order"
RIGHT_KEY = "__right_key"


def missing_match_key_error(pgi: PostgresQLInterface, key: str, table: SqlTableSchema) -> Exception:
    if any(schema.source == "data" and schema.has_column(key) for _, schema in pgi.schema.get_tables()):
        return ColumnNotFoundError(key.upper(), table.dataset_name)
    return InvalidMatchKeyError(f"Match key {key.upper()} is not a variable in any dataset in the study")


def _key_condition(left: SqlColumnSchema, right: SqlColumnSchema, left_sql: str, right_sql: str) -> str:
    if left.type == right.type:
        return f"{left_sql} = {right_sql}"
    return numeric_aware_equals_sql(left_sql, right_sql)


@dataclass
class JoinSource:
    """What an INNER join view was built from, so a rule can check its right table with EXISTS instead of the view."""

    left: SqlTableSchema
    right: SqlTableSchema
    keys: Tuple[Tuple[SqlColumnSchema, SqlColumnSchema], ...]
    right_columns: Tuple[Tuple[str, str], ...]
    rows_read: bool = False  # a rule has read the view's joined rows

    def right_relation(self) -> str:
        """
        The right table with every column renamed: data columns to their hash in the join view, the rest to
        reserved names. Nothing in it shares a name with a left column, so an unqualified left column in a
        rule's checks can't be read from the right row instead.
        """
        order_hash = self.right.get_column_hash(SOURCE_ROW_NUMBER) or "id"
        items = [f"id AS {RIGHT_ID}", f"{order_hash} AS {RIGHT_ORDER}"]
        items += [f"{right_key.hash} AS {RIGHT_KEY}{index}" for index, (_, right_key) in enumerate(self.keys)]
        items += [f"{column} AS {joined}" for column, joined in self.right_columns]
        return f"(SELECT {', '.join(items)} FROM {self.right.hash})"

    def on(self, left_alias: str, right_alias: str) -> str:
        """Join condition between the left table and right_relation()."""
        return " AND ".join(
            _key_condition(left_key, right_key, f"{left_alias}.{left_key.hash}", f"{right_alias}.{RIGHT_KEY}{index}")
            for index, (left_key, right_key) in enumerate(self.keys)
        )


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

        keys = SqlJoinMerge._pivot_keys(pgi, left, right, pivot_left, pivot_right)
        join_conditions = [
            _key_condition(left_column, right_column, f"l.{left_column.hash}", f"r.{right_column.hash}")
            for left_column, right_column in keys
        ]
        if extra_conditions:
            join_conditions.extend(extra_conditions)

        name = f"{left.name}_{type}_{right.name}_ON_{'_'.join(join_conditions)}"
        if right_source:
            name += f"_FROM_{right_source}"
        right_sql = right_source or right.hash
        if unique_right:
            name += "_UNIQUE_RIGHT"
            unique_keys = ", ".join(f"u.{right_column.hash}" for _, right_column in keys)
            right_sql = f"(SELECT DISTINCT ON ({unique_keys}) * FROM {right_sql} u ORDER BY {unique_keys}, u.id)"
        stored_hash = SqlTableSchema.derived(f"{name}_stored", pgi).hash

        existing = pgi.schema.get_table(name)
        if existing is not None:
            # rules check a join_source join with EXISTS, so it is stored only once they read its rows
            if existing.join_source is None:
                SqlJoinMerge._store_view(pgi, existing)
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
            if type == "INNER" and not extra_conditions and not unique_right:
                schema.join_source = JoinSource(left, right, tuple(keys), tuple(right_columns))
        pgi.schema.add_table(schema)

        return schema

    @staticmethod
    def note_rule_read(pgi: PostgresQLInterface, schema: SqlTableSchema, sql: str) -> None:
        """
        A rule is about to run sql on schema. A join view its sql reads, which a rule has read before,
        is stored so the rules after don't build the join again.
        """
        while schema.join_source is not None:
            join = schema.join_source
            if schema.hash in sql:
                if join.rows_read:
                    SqlJoinMerge._store_view(pgi, schema)
                join.rows_read = True
            schema = join.left

    @staticmethod
    def _store_view(pgi: PostgresQLInterface, schema: SqlTableSchema) -> None:
        stored_hash = SqlTableSchema.derived(f"{schema.name}_stored", pgi).hash
        if schema.hash == stored_hash:
            return
        view_hash = schema.hash
        SqlJoinMerge._store(pgi, schema, f"SELECT * FROM {view_hash}", stored_hash)
        # anything already built on the view reads the table from now on
        pgi.execute_sql(f"CREATE OR REPLACE VIEW {view_hash} AS SELECT * FROM {stored_hash}")

    @staticmethod
    def _store(pgi: PostgresQLInterface, schema: SqlTableSchema, body: str, table_hash: str) -> None:
        pgi.execute_sql(f"CREATE UNLOGGED TABLE {table_hash} AS {body}")
        pgi.execute_sql(f"ANALYZE {table_hash}")
        schema.hash = table_hash

    @staticmethod
    def _pivot_keys(
        pgi: PostgresQLInterface,
        left: SqlTableSchema,
        right: SqlTableSchema,
        pivot_left: list[str],
        pivot_right: list[str],
    ) -> List[Tuple[SqlColumnSchema, SqlColumnSchema]]:
        keys = []
        for l_var, r_var in zip(pivot_left, pivot_right):
            left_column = left.get_column(l_var)
            right_column = right.get_column(r_var)
            if left_column is None:
                raise missing_match_key_error(pgi, l_var, left)
            if right_column is None:
                raise missing_match_key_error(pgi, r_var, right)
            keys.append((left_column, right_column))
        return keys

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
