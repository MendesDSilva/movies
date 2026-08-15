from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("yaml")

from movies_pipeline.bronze import SOURCE_COLUMNS, read_bronze
from movies_pipeline.config import load_config


def test_bronze_rejects_schema_drift(spark, tmp_path: Path) -> None:
    data = tmp_path / "data"
    config_dir = tmp_path / "config"
    data.mkdir()
    config_dir.mkdir()
    (data / "source.csv").write_text("Wrong,Title\nvalue,movie\n", encoding="utf-8")
    (config_dir / "pipeline.yaml").write_text("""
data_root: data
source_file: source.csv
bronze_path: bronze
silver_path: silver
gold_path: gold
gold_database: output.duckdb
csv: {encoding: UTF-8, delimiter: ',', header: true}
write_mode: overwrite
spark: {app_name: test, master: 'local[1]', shuffle_partitions: 1}
""", encoding="utf-8")
    with pytest.raises(ValueError, match="Schema da fonte divergente"):
        read_bronze(spark, load_config(config_dir / "pipeline.yaml"))


def test_source_contract_has_fourteen_columns() -> None:
    assert len(SOURCE_COLUMNS) == 14
