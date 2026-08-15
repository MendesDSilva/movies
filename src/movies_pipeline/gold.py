from __future__ import annotations

import os
import tempfile
from pathlib import Path

import duckdb


ENTITY_SQL = {
    "genero": "generos",
    "diretor": "diretor",
    "roteirista": "roteirista",
}


def _quote_path(path: Path) -> str:
    return str(path).replace("\\", "/").replace("'", "''")


def _create_entities(connection: duckdb.DuckDBPyConnection, entity: str, source_column: str) -> None:
    singular = entity
    connection.execute(f"""
        CREATE TABLE dim_{singular} AS
        WITH valores AS (
            SELECT lower(trim(valor)) AS nome_normalizado, min(trim(valor)) AS nome
            FROM silver, unnest(string_split({source_column}, ',')) AS itens(valor)
            WHERE nullif(trim(valor), '') IS NOT NULL
            GROUP BY lower(trim(valor))
        )
        SELECT sha256(nome_normalizado) AS id_{singular}, nome
        FROM valores
        ORDER BY nome
    """)
    connection.execute(f"""
        CREATE TABLE ponte_filme_{singular} AS
        SELECT DISTINCT s.id_filme, d.id_{singular}
        FROM silver s
        CROSS JOIN unnest(string_split(s.{source_column}, ',')) AS itens(valor)
        JOIN dim_{singular} d ON lower(d.nome) = lower(trim(valor))
        ORDER BY s.id_filme, d.id_{singular}
    """)


def build_gold(silver_path: Path, target_path: Path) -> None:
    parquet_glob = silver_path / "*.parquet"
    if not silver_path.is_dir() or not any(silver_path.glob("*.parquet")):
        raise FileNotFoundError(f"Parquet Silver não encontrado: {parquet_glob}")
    target_path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary_name = tempfile.mkstemp(prefix=f".{target_path.stem}-", suffix=".duckdb", dir=target_path.parent)
    os.close(handle)
    temporary_path = Path(temporary_name)
    temporary_path.unlink()
    try:
        connection = duckdb.connect(str(temporary_path))
        try:
            connection.execute(f"CREATE VIEW silver AS SELECT * FROM read_parquet('{_quote_path(parquet_glob)}')")
            connection.execute("""
                CREATE TABLE dim_filme AS SELECT
                    id_filme, titulo, sinopse, classificacao_indicativa,
                    duracao_minutos, ano_lancamento, nota_imdb,
                    quantidade_avaliacoes, orcamento_usd,
                    bilheteria_eua_canada_usd, bilheteria_mundial_usd,
                    bilheteria_abertura_eua_canada_usd,
                    data_abertura_eua_canada
                FROM silver ORDER BY id_filme
            """)
            for entity, source_column in ENTITY_SQL.items():
                _create_entities(connection, entity, source_column)
            connection.execute("""
                CREATE TABLE mart_filmes_por_ano AS SELECT
                    ano_lancamento,
                    count(*) AS quantidade_filmes,
                    avg(duracao_minutos) AS media_duracao_minutos,
                    avg(nota_imdb) AS media_nota_imdb,
                    sum(quantidade_avaliacoes) AS total_avaliacoes,
                    sum(orcamento_usd) AS total_orcamento_usd,
                    sum(bilheteria_eua_canada_usd) AS total_bilheteria_eua_canada_usd,
                    sum(bilheteria_mundial_usd) AS total_bilheteria_mundial_usd
                FROM dim_filme GROUP BY ano_lancamento ORDER BY ano_lancamento
            """)
            connection.execute("""
                CREATE TABLE mart_desempenho_por_genero AS SELECT
                    g.id_genero, g.nome AS genero,
                    count(DISTINCT f.id_filme) AS quantidade_filmes,
                    avg(f.nota_imdb) AS media_nota_imdb,
                    avg(f.duracao_minutos) AS media_duracao_minutos,
                    sum(f.quantidade_avaliacoes) AS total_avaliacoes,
                    sum(f.orcamento_usd) AS total_orcamento_usd,
                    sum(f.bilheteria_eua_canada_usd) AS total_bilheteria_eua_canada_usd,
                    sum(f.bilheteria_mundial_usd) AS total_bilheteria_mundial_usd
                FROM dim_genero g
                JOIN ponte_filme_genero p USING (id_genero)
                JOIN dim_filme f USING (id_filme)
                GROUP BY g.id_genero, g.nome ORDER BY g.nome
            """)
            connection.execute("""
                CREATE VIEW vw_dicionario_dados AS
                WITH descricoes(tabela, coluna, descricao) AS (VALUES
                    ('mart_desempenho_por_genero', 'total_orcamento_usd', 'Valor integral por gênero; não somar entre gêneros como total global.'),
                    ('mart_desempenho_por_genero', 'total_bilheteria_eua_canada_usd', 'Valor integral por gênero; não somar entre gêneros como total global.'),
                    ('mart_desempenho_por_genero', 'total_bilheteria_mundial_usd', 'Valor integral por gênero; não somar entre gêneros como total global.')
                )
                SELECT
                    c.table_name AS tabela, c.column_name AS coluna,
                    c.data_type AS tipo, coalesce(d.descricao, '') AS descricao
                FROM information_schema.columns c
                LEFT JOIN descricoes d
                  ON d.tabela = c.table_name AND d.coluna = c.column_name
                WHERE c.table_schema = 'main'
                ORDER BY c.table_name, c.ordinal_position
            """)
            expected = 10
            count = connection.execute("""
                SELECT count(*) FROM information_schema.tables
                WHERE table_schema = 'main' AND table_name <> 'silver'
            """).fetchone()[0]
            if count != expected:
                raise RuntimeError(f"Gold incompleta: esperados {expected} objetos publicados, encontrados {count}")
            orphan_count = sum(connection.execute(f"""
                SELECT count(*) FROM ponte_filme_{entity} p
                LEFT JOIN dim_filme f USING (id_filme)
                LEFT JOIN dim_{entity} d USING (id_{entity})
                WHERE f.id_filme IS NULL OR d.id_{entity} IS NULL
            """).fetchone()[0] for entity in ENTITY_SQL)
            if orphan_count:
                raise RuntimeError(f"Gold inválida: {orphan_count} relacionamento(s) órfão(s)")
            connection.execute("CHECKPOINT")
        finally:
            connection.close()
        os.replace(temporary_path, target_path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
