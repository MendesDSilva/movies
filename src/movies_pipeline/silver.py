from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame, Window, functions as F, types as T


SILVER_SCHEMA = T.StructType([
    T.StructField("id_filme", T.StringType(), False),
    T.StructField("titulo", T.StringType(), True),
    T.StructField("sinopse", T.StringType(), True),
    T.StructField("diretor", T.StringType(), True),
    T.StructField("roteirista", T.StringType(), True),
    T.StructField("generos", T.StringType(), True),
    T.StructField("classificacao_indicativa", T.StringType(), True),
    T.StructField("duracao_minutos", T.IntegerType(), True),
    T.StructField("ano_lancamento", T.IntegerType(), True),
    T.StructField("nota_imdb", T.DecimalType(3, 1), True),
    T.StructField("quantidade_avaliacoes", T.LongType(), True),
    T.StructField("orcamento_usd", T.DecimalType(18, 2), True),
    T.StructField("bilheteria_eua_canada_usd", T.DecimalType(18, 2), True),
    T.StructField("bilheteria_mundial_usd", T.DecimalType(18, 2), True),
    T.StructField("bilheteria_abertura_eua_canada_usd", T.DecimalType(18, 2), True),
    T.StructField("data_abertura_eua_canada", T.DateType(), True),
    T.StructField("arquivo_origem", T.StringType(), True),
    T.StructField("data_hora_ingestao", T.TimestampType(), True),
])


def clean_text(column: Column) -> Column:
    cleaned = F.trim(F.regexp_replace(column, r"\s+", " "))
    return F.when(cleaned != "", cleaned)


def parse_runtime(column: Column) -> Column:
    hours = F.regexp_extract(column, r"(?i)(\d+)\s*h", 1)
    minutes = F.regexp_extract(column, r"(?i)(\d+)\s*m", 1)
    valid = column.rlike(r"(?i)^\s*(?:\d+\s*h)?\s*(?:\d+\s*m)?\s*$") & column.rlike(r"\d")
    total = F.coalesce(F.when(hours != "", hours.cast("int")), F.lit(0)) * 60 + F.coalesce(
        F.when(minutes != "", minutes.cast("int")), F.lit(0)
    )
    return F.when(valid, total.cast("int"))


def parse_rating_count(column: Column) -> Column:
    normalized = F.upper(F.regexp_replace(F.trim(column), ",", ""))
    number = F.regexp_extract(normalized, r"^(\d+(?:\.\d+)?)", 1).cast("decimal(20,3)")
    multiplier = (
        F.when(normalized.endswith("K"), F.lit(1000))
        .when(normalized.endswith("M"), F.lit(1000000))
        .otherwise(F.lit(1))
    )
    return F.when(normalized.rlike(r"^\d+(?:\.\d+)?[KM]?$"), F.round(number * multiplier).cast("long"))


def parse_money(column: Column) -> Column:
    amount = F.regexp_extract(F.trim(column), r"^\$?([\d,]+(?:\.\d{1,2})?)", 1)
    normalized = F.regexp_replace(amount, ",", "")
    return F.when(amount != "", normalized.cast("decimal(18,2)"))


def transform_silver(bronze: DataFrame) -> DataFrame:
    opening = F.col("Opening Weekend Gross in US & Canada")
    projected = bronze.select(
        clean_text(F.col("Title")).alias("titulo"),
        clean_text(F.col("Summary")).alias("sinopse"),
        clean_text(F.col("Director")).alias("diretor"),
        clean_text(F.col("Writer")).alias("roteirista"),
        clean_text(F.col("Main Genres")).alias("generos"),
        clean_text(F.col("Motion Picture Rating")).alias("classificacao_indicativa"),
        parse_runtime(F.col("Runtime")).alias("duracao_minutos"),
        F.when(F.trim(F.col("Release Year")).rlike(r"^\d{4}$"), F.trim(F.col("Release Year")).cast("int")).alias("ano_lancamento"),
        F.when(F.trim(F.col("Rating")).rlike(r"^\d+(?:\.\d+)?/10$"), F.regexp_extract(F.col("Rating"), r"^(\d+(?:\.\d+)?)", 1).cast("decimal(3,1)")).alias("nota_imdb"),
        parse_rating_count(F.col("Number of Ratings")).alias("quantidade_avaliacoes"),
        parse_money(F.col("Budget")).alias("orcamento_usd"),
        parse_money(F.col("Gross in US & Canada")).alias("bilheteria_eua_canada_usd"),
        parse_money(F.col("Gross worldwide")).alias("bilheteria_mundial_usd"),
        parse_money(F.regexp_extract(opening, r"^(\$[\d,]+(?:\.\d{1,2})?)", 1)).alias("bilheteria_abertura_eua_canada_usd"),
        F.to_date(F.regexp_extract(opening, r"([A-Za-z]{3}\s+\d{1,2},\s+\d{4})$", 1), "MMM d, yyyy").alias("data_abertura_eua_canada"),
        F.col("arquivo_origem"),
        F.col("data_hora_ingestao"),
    )
    key = F.concat_ws("|", F.lower(F.col("titulo")), F.col("ano_lancamento").cast("string"), F.lower(F.coalesce(F.col("diretor"), F.lit(""))))
    with_id = projected.withColumn("id_filme", F.sha2(key, 256))
    business_columns = [field.name for field in SILVER_SCHEMA if field.name not in {"id_filme", "arquivo_origem", "data_hora_ingestao"}]
    completeness = reduce(lambda left, right: left + right, [F.col(name).isNotNull().cast("int") for name in business_columns])
    stable_values = [F.coalesce(F.col(name).cast("string"), F.lit("∅")) for name in business_columns]
    ranked = (
        with_id.withColumn("_completude", completeness)
        .withColumn("_hash_registro", F.sha2(F.concat_ws("|", *stable_values), 256))
        .withColumn("_ordem", F.row_number().over(Window.partitionBy("id_filme").orderBy(F.desc("_completude"), F.asc("_hash_registro"))))
    )
    return ranked.where(F.col("_ordem") == 1).select(*[field.name for field in SILVER_SCHEMA])


def filter_publishable_silver(df: DataFrame) -> DataFrame:
    """Remove registros cuja chave de negócio não pode ser formada."""
    return df.where(F.col("titulo").isNotNull() & F.col("ano_lancamento").isNotNull())
