from pyspark.sql import DataFrame, functions as F

AIRBYTE_COLS = [
    "_airbyte_raw_id", "_airbyte_extracted_at",
    "_airbyte_meta", "_airbyte_generation_id", "ingested_at"
]
def standardize_columns(df: DataFrame) -> DataFrame:
    for c in df.columns:
        df = df.withColumnRenamed(c, c.strip().lower().replace(" ", "_"))
    return df

def trim_and_nullify(df: DataFrame) -> DataFrame:
    for name, dtype in df.dtypes:
        if dtype == "string":
            trimmed = F.trim(F.col(name))
            df = df.withColumn(name, F.when(trimmed == "", None).otherwise(trimmed))
    return df
def drop_column(df: DataFrame) -> DataFrame:
    return df.drop(*AIRBYTE_COLS)
    
    
def cast_columns(df: DataFrame, casts: dict) -> DataFrame:
    for col, dtype in casts.items():
        df = df.withColumn(col, F.col(col).cast(dtype))
    return df


def clean_table(df: DataFrame, rules: dict) -> DataFrame:
    df = standardize_columns(df)
    df = trim_and_nullify(df)
    df = cast_columns(df, rules.get("casts", {}))
    df = drop_column(df)
    return df