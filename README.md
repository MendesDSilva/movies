# Pipeline Medalhão de Filmes

Pipeline local e idempotente que transforma `data/IMDbMovies.csv` em Bronze e Silver (Parquet) e publica um modelo Gold no DuckDB para consumo pelo Power BI.

## Requisitos

- Python 3.11 ou 3.12;
- Java 17 com `JAVA_HOME` configurado;
- dependências declaradas em `pyproject.toml`.

## Instalação e execução

No PowerShell, a partir da raiz do projeto:

```powershell
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
pytest
movies-pipeline --config config/pipeline.yaml
```

O resultado final é `data/gold/projeto_gold.duckdb`. Bronze e Silver são recriadas em modo `overwrite`; o banco Gold é montado em arquivo temporário e substituído apenas após validação completa.

Registros sem título ou ano são excluídos da Silver porque não permitem formar a chave de negócio. A quantidade excluída é registrada explicitamente no log da execução.

## Modelo Gold

- `dim_filme`;
- `dim_genero`, `dim_diretor`, `dim_roteirista`;
- `ponte_filme_genero`, `ponte_filme_diretor`, `ponte_filme_roteirista`;
- `mart_filmes_por_ano`, `mart_desempenho_por_genero`;
- `vw_dicionario_dados`.

As métricas financeiras do mart por gênero são atribuídas integralmente a cada gênero de um filme multigênero. Portanto, não devem ser somadas entre gêneros para calcular um total global.

O design completo e as regras de qualidade estão em `docs/superpowers/specs/2026-08-14-pipeline-medalhao-filmes-design.md`.
