from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from movies_pipeline.bronze import SOURCE_COLUMNS
from movies_pipeline.silver import filter_publishable_silver, transform_silver


def _row(**overrides):
    values = {
        "Title": " Movie   Name ", "Summary": " A  summary ", "Director": "Jane Doe",
        "Writer": "John Doe", "Main Genres": "Drama, Comedy", "Motion Picture Rating": "PG-13",
        "Runtime": "2h 38m", "Release Year": "2023", "Rating": "7.2/10",
        "Number of Ratings": "9.1K", "Budget": "$1,200,000",
        "Gross in US & Canada": "$2,500,000", "Gross worldwide": "$5,000,000",
        "Opening Weekend Gross in US & Canada": "$322,651Nov 19, 2023",
    }
    values.update(overrides)
    return tuple(values[column] for column in SOURCE_COLUMNS) + ("source.csv", datetime(2026, 1, 1))


def test_transform_parses_and_normalizes_values(spark) -> None:
    df = spark.createDataFrame([_row()], [*SOURCE_COLUMNS, "arquivo_origem", "data_hora_ingestao"])
    result = transform_silver(df).first()
    assert result.titulo == "Movie Name"
    assert result.duracao_minutos == 158
    assert result.nota_imdb == Decimal("7.2")
    assert result.quantidade_avaliacoes == 9100
    assert result.orcamento_usd == Decimal("1200000.00")
    assert str(result.data_abertura_eua_canada) == "2023-11-19"
    assert len(result.id_filme) == 64


def test_deduplication_keeps_most_complete_row(spark) -> None:
    incomplete = _row(Summary=None, Budget=None)
    complete = _row(Summary="Complete", Budget="$1,000")
    df = spark.createDataFrame([incomplete, complete], [*SOURCE_COLUMNS, "arquivo_origem", "data_hora_ingestao"])
    rows = transform_silver(df).collect()
    assert len(rows) == 1
    assert rows[0].sinopse == "Complete"


def test_invalid_business_key_is_excluded_before_publication(spark) -> None:
    df = spark.createDataFrame(
        [_row(), _row(**{"Title": "No Year", "Release Year": None})],
        [*SOURCE_COLUMNS, "arquivo_origem", "data_hora_ingestao"],
    )
    assert filter_publishable_silver(transform_silver(df)).count() == 1


@pytest.mark.parametrize(("value", "expected"), [("45m", 45), ("2h", 120), ("bad", None)])
def test_runtime_edge_cases(spark, value, expected) -> None:
    df = spark.createDataFrame([_row(Runtime=value)], [*SOURCE_COLUMNS, "arquivo_origem", "data_hora_ingestao"])
    assert transform_silver(df).first().duracao_minutos == expected


def test_budget_accepts_estimated_suffix(spark) -> None:
    df = spark.createDataFrame(
        [_row(Budget="$100,000,000 (estimated)")],
        [*SOURCE_COLUMNS, "arquivo_origem", "data_hora_ingestao"],
    )
    assert transform_silver(df).first().orcamento_usd == Decimal("100000000.00")
