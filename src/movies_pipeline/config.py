from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


class ConfigurationError(ValueError):
    """Configuração ausente ou inválida."""


@dataclass(frozen=True)
class CsvConfig:
    encoding: str
    delimiter: str
    header: bool


@dataclass(frozen=True)
class SparkConfig:
    app_name: str
    master: str
    shuffle_partitions: int


@dataclass(frozen=True)
class PipelineConfig:
    project_root: Path
    data_root: Path
    source_path: Path
    bronze_path: Path
    silver_path: Path
    gold_path: Path
    gold_database_path: Path
    csv: CsvConfig
    write_mode: str
    spark: SparkConfig


def _required(mapping: dict[str, Any], key: str) -> Any:
    if key not in mapping:
        raise ConfigurationError(f"Campo obrigatório ausente: {key}")
    return mapping[key]


def _relative_path(value: Any, field: str) -> Path:
    path = Path(str(value))
    if path.is_absolute() or ".." in path.parts:
        raise ConfigurationError(f"{field} deve ser um caminho relativo seguro")
    return path


def load_config(path: str | Path = "config/pipeline.yaml") -> PipelineConfig:
    config_path = Path(path).resolve()
    if not config_path.is_file():
        raise ConfigurationError(f"Arquivo de configuração não encontrado: {config_path}")
    try:
        raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigurationError(f"YAML inválido: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigurationError("A raiz da configuração deve ser um objeto YAML")

    project_root = config_path.parent.parent
    data_root_rel = _relative_path(_required(raw, "data_root"), "data_root")
    data_root = project_root / data_root_rel
    csv_raw = _required(raw, "csv")
    spark_raw = _required(raw, "spark")
    if not isinstance(csv_raw, dict) or not isinstance(spark_raw, dict):
        raise ConfigurationError("csv e spark devem ser objetos")

    delimiter = str(_required(csv_raw, "delimiter"))
    if len(delimiter) != 1:
        raise ConfigurationError("csv.delimiter deve conter exatamente um caractere")
    write_mode = str(_required(raw, "write_mode")).lower()
    if write_mode != "overwrite":
        raise ConfigurationError("write_mode deve ser overwrite para garantir idempotência")
    shuffle_partitions = _required(spark_raw, "shuffle_partitions")
    if not isinstance(shuffle_partitions, int) or shuffle_partitions < 1:
        raise ConfigurationError("spark.shuffle_partitions deve ser inteiro positivo")

    source = _relative_path(_required(raw, "source_file"), "source_file")
    bronze = _relative_path(_required(raw, "bronze_path"), "bronze_path")
    silver = _relative_path(_required(raw, "silver_path"), "silver_path")
    gold = _relative_path(_required(raw, "gold_path"), "gold_path")
    database = _relative_path(_required(raw, "gold_database"), "gold_database")
    return PipelineConfig(
        project_root=project_root,
        data_root=data_root,
        source_path=data_root / source,
        bronze_path=data_root / bronze,
        silver_path=data_root / silver,
        gold_path=data_root / gold,
        gold_database_path=data_root / gold / database,
        csv=CsvConfig(
            encoding=str(_required(csv_raw, "encoding")),
            delimiter=delimiter,
            header=bool(_required(csv_raw, "header")),
        ),
        write_mode=write_mode,
        spark=SparkConfig(
            app_name=str(_required(spark_raw, "app_name")),
            master=str(_required(spark_raw, "master")),
            shuffle_partitions=shuffle_partitions,
        ),
    )

