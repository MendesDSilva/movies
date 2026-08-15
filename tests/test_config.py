from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("yaml")

from movies_pipeline.config import ConfigurationError, load_config


VALID = """\
data_root: data
source_file: source.csv
bronze_path: bronze
silver_path: silver
gold_path: gold
gold_database: output.duckdb
csv:
  encoding: UTF-8
  delimiter: ','
  header: true
write_mode: overwrite
spark:
  app_name: test
  master: local[1]
  shuffle_partitions: 1
"""


def test_load_config_resolves_paths_from_project_root(tmp_path: Path) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    path = config_dir / "pipeline.yaml"
    path.write_text(VALID, encoding="utf-8")

    config = load_config(path)

    assert config.source_path == tmp_path / "data" / "source.csv"
    assert config.gold_database_path == tmp_path / "data" / "gold" / "output.duckdb"


def test_load_config_rejects_unsafe_path(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text(VALID.replace("data_root: data", "data_root: ../data"), encoding="utf-8")
    with pytest.raises(ConfigurationError, match="caminho relativo seguro"):
        load_config(path)


def test_load_config_rejects_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="não encontrado"):
        load_config(tmp_path / "missing.yaml")
