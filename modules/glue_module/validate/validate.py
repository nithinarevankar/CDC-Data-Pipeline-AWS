from pyspark.sql import DataFrame



class SchemaMismatchError(Exception):
    """Raised when a table has missing or unexpected columns."""


def _normalize(name: str) -> str:
    return name.strip().lower().replace(" ", "_")


def validate_columns(df: DataFrame, expected: list, table: str) -> None:
    actual = {_normalize(c) for c in df.columns}
    expected_set = {_normalize(c) for c in expected}


    missing = sorted(expected_set - actual)   
    extra = sorted(actual - expected_set)     

    problems = []
    if missing:
        problems.append(f"missing {len(missing)} column(s): {missing}")
    if extra:
        problems.append(f"unexpected {len(extra)} column(s): {extra}")

    if problems:
        raise SchemaMismatchError(
            f"[{table}] expected {len(expected_set)} columns, got {len(actual)}. "
            + "; ".join(problems)
        )