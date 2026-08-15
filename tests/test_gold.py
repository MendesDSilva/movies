from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from movies_pipeline.gold import build_gold


def test_build_gold_creates_model_and_bridges(tmp_path: Path) -> None:
    silver = tmp_path / "silver"
    silver.mkdir()
    rows = {
        "id_filme": ["f1", "f2"], "titulo": ["One", "Two"], "sinopse": [None, None],
        "diretor": ["Ana, Bob", "Ana"], "roteirista": ["Carla", "Dan"],
        "generos": ["Drama, Comedy", "Drama"], "classificacao_indicativa": [None, None],
        "duracao_minutos": [100, 120], "ano_lancamento": [2020, 2020],
        "nota_imdb": [Decimal("8.0"), Decimal("6.0")], "quantidade_avaliacoes": [100, 50],
        "orcamento_usd": [Decimal("10.00"), Decimal("20.00")],
        "bilheteria_eua_canada_usd": [Decimal("30.00"), Decimal("40.00")],
        "bilheteria_mundial_usd": [Decimal("50.00"), Decimal("60.00")],
        "bilheteria_abertura_eua_canada_usd": [Decimal("5.00"), Decimal("6.00")],
        "data_abertura_eua_canada": [date(2020, 1, 1), date(2020, 2, 1)],
        "arquivo_origem": ["x", "x"], "data_hora_ingestao": [datetime(2026, 1, 1)] * 2,
    }
    pq.write_table(pa.table(rows), silver / "part-00000.parquet")
    target = tmp_path / "gold" / "movies.duckdb"

    build_gold(silver, target)

    with duckdb.connect(str(target), read_only=True) as connection:
        assert connection.execute("SELECT count(*) FROM dim_filme").fetchone()[0] == 2
        assert connection.execute("SELECT count(*) FROM ponte_filme_genero").fetchone()[0] == 3
        drama = connection.execute("SELECT quantidade_filmes FROM mart_desempenho_por_genero WHERE genero = 'Drama'").fetchone()
        assert drama == (2,)

