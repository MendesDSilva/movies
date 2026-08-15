from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, functions as F

from .config import PipelineConfig


SOURCE_COLUMNS = (
    "Title", "Summary", "Director", "Writer", "Main Genres",
    "Motion Picture Rating", "Runtime", "Release Year", "Rating",
    "Number of Ratings", "Budget", "Gross in US & Canada",
    "Gross worldwide", "Opening Weekend Gross in US & Canada",
)
def read_bronze(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    if not config.source_path.is_file():
        raise FileNotFoundError(f"Fonte não encontrada: {config.source_path}")
    source = spark.read.options(
            header=config.csv.header,
            encoding=config.csv.encoding,
            sep=config.csv.delimiter,
            mode="FAILFAST",
            multiLine=True,
            quote='"',
            escape='"',
        ).csv(str(config.source_path))
    if tuple(source.columns) != SOURCE_COLUMNS:
        raise ValueError(
            "Schema da fonte divergente: "
            f"esperado={list(SOURCE_COLUMNS)}; recebido={source.columns}"
        )
    return (
        source.select(*[F.col(name).cast("string").alias(name) for name in SOURCE_COLUMNS])
        .withColumn("arquivo_origem", F.input_file_name())
        .withColumn("data_hora_ingestao", F.current_timestamp())
    )


def write_bronze(df: DataFrame, config: PipelineConfig) -> None:
    df.write.mode(config.write_mode).parquet(str(config.bronze_path))
