from __future__ import annotations

import argparse
import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .bronze import read_bronze, write_bronze
from .config import PipelineConfig, load_config
from .gold import build_gold
from .quality import validate_silver
from .silver import filter_publishable_silver, transform_silver

LOGGER = logging.getLogger("movies_pipeline")
T = TypeVar("T")


def _stage(name: str, action: Callable[[], T]) -> T:
    started = time.monotonic()
    LOGGER.info("Etapa %s iniciada", name)
    try:
        result = action()
    except Exception:
        LOGGER.exception("Etapa %s falhou após %.2fs", name, time.monotonic() - started)
        raise
    LOGGER.info("Etapa %s concluída em %.2fs", name, time.monotonic() - started)
    return result


def create_spark(config: PipelineConfig) -> SparkSession:
    return (
        SparkSession.builder.appName(config.spark.app_name)
        .master(config.spark.master)
        .config("spark.sql.shuffle.partitions", str(config.spark.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def run(config_path: str | Path = "config/pipeline.yaml") -> None:
    config = load_config(config_path)
    spark = create_spark(config)
    try:
        bronze = _stage("bronze_leitura", lambda: read_bronze(spark, config)).cache()
        input_count = bronze.count()
        _stage("bronze_escrita", lambda: write_bronze(bronze, config))
        LOGGER.info("Bronze: %d registros", input_count)
        transformed = _stage("silver_transformacao", lambda: transform_silver(bronze)).cache()
        invalid_key_count = transformed.where(
            F.col("titulo").isNull() | F.col("ano_lancamento").isNull()
        ).count()
        silver = filter_publishable_silver(transformed).cache()
        if invalid_key_count:
            LOGGER.warning(
                "Silver: %d registro(s) excluído(s) por chave de negócio inválida",
                invalid_key_count,
            )
        metrics = _stage("silver_qualidade", lambda: validate_silver(silver))
        duplicate_count = input_count - invalid_key_count - metrics.row_count
        LOGGER.info("Silver: %d registros; %d removidos por deduplicação; nulos tipados=%s", metrics.row_count, duplicate_count, metrics.null_counts)
        _stage("silver_escrita", lambda: silver.write.mode(config.write_mode).parquet(str(config.silver_path)))
        bronze.unpersist()
        transformed.unpersist()
        silver.unpersist()
        _stage("gold_publicacao", lambda: build_gold(config.silver_path, config.gold_database_path))
        LOGGER.info("Pipeline concluído: %s", config.gold_database_path)
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Executa o pipeline medalhão de filmes")
    parser.add_argument("--config", default="config/pipeline.yaml")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    run(args.config)


if __name__ == "__main__":
    main()
