import hashlib
import base64
import re


def generate_hash(input_string: str, length: int = 10) -> str:
    hash_bytes = hashlib.sha256(input_string.encode("utf-8")).digest()
    hash_b64 = base64.urlsafe_b64encode(hash_bytes).decode("utf-8")
    alphanum_hash = re.sub(r"[^a-zA-Z0-9]", "", hash_b64).lower()

    clean_input = re.sub(r"[^a-zA-Z0-9]", "_", input_string).lower()
    if not clean_input or not clean_input[0].isalpha():
        clean_input = "v_" + clean_input
    clean_input = clean_input[:50]

    return f"{clean_input}_{alphanum_hash[:length]}"


def quote_literal_sql(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


# Matches a plain or scientific-notation numeric literal (e.g. "1", "-1.5", "1E5", "1e+15").
NUMERIC_LITERAL_PATTERN = r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$"


def safe_numeric_cast_sql(value_sql: str) -> str:
    """
    Safely cast a SQL expression to NUMERIC, returning NULL instead of raising a Postgres
    cast error when the underlying text isn't a valid number. Recognizes scientific
    notation, so a value like '1E5' is treated as numeric.
    """
    return f"""CASE
            WHEN TRIM(CAST({value_sql} AS TEXT)) ~ '{NUMERIC_LITERAL_PATTERN}'
                THEN CAST(TRIM(CAST({value_sql} AS TEXT)) AS NUMERIC)
            ELSE NULL
        END"""


def float_tolerant_numeric_sql(value_sql: str) -> str:
    # Whole numbers stay exact; only fractions are rounded to 15 digits
    n = safe_numeric_cast_sql(value_sql)
    return f"(CASE WHEN {n} = TRUNC({n}) THEN {n} ELSE CAST(CAST({n} AS DOUBLE PRECISION) AS NUMERIC) END)"


def numeric_aware_equals_sql(left_sql: str, right_sql: str) -> str:
    """
    Compare two SQL expressions for equality, numerically when both sides parse as numbers
    and as plain text otherwise.
    One key per side rather than a CASE over both, so Postgres can hash join on it: a CASE mixing
    both sides is evaluated for every pair of rows, and isn't allowed as a FULL JOIN's only condition.
    """
    return f"(({numeric_aware_key_sql(left_sql)}) = ({numeric_aware_key_sql(right_sql)}))"


def numeric_aware_key_sql(value_sql: str) -> str:
    """
    A text key, usable as a hash join key, on which two values are equal exactly when they are
    numerically equal (both parse as numbers) or textually equal (otherwise). Numbers become
    canonical decimal text (1.50, 1.5 and 15E-1 all give '1.5'), anything else is left as it is.
    """
    text = f"CAST({value_sql} AS TEXT)"
    number = f"CAST(CAST(TRIM({text}) AS NUMERIC) AS TEXT)"
    return f"""CASE
            WHEN TRIM({text}) ~ '{NUMERIC_LITERAL_PATTERN}'
                THEN CASE WHEN POSITION('.' IN {number}) > 0 THEN RTRIM(RTRIM({number}, '0'), '.') ELSE {number} END
            ELSE {text}
        END"""
