from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame, functions as F

from .silver import SILVER_SCHEMA


class DataQualityError(RuntimeError):
    """Uma regra crítica de qualidade impediu a publicação."""


@dataclass(frozen=True)
class QualityMetrics:
    row_count: int
    null_counts: dict[str, int]


def _violations(df: DataFrame, condition) -> int:
    return df.where(condition).limit(1_000_001).count()


def validate_silver(df: DataFrame, current_year: int | None = None) -> QualityMetrics:
    year = current_year or date.today().year
    expected = [(field.name, field.dataType.simpleString()) for field in SILVER_SCHEMA]
    actual = [(field.name, field.dataType.simpleString()) for field in df.schema]
    if actual != expected:
        raise DataQualityError(f"schema_silver: esperado={expected}; recebido={actual}")

    row_count = df.count()
    if row_count == 0:
        raise DataQualityError("dataset_nao_vazio: a Silver não contém registros")

    rules = {
        "id_filme_nao_nulo": F.col("id_filme").isNull(),
        "chave_negocio_valida": F.col("titulo").isNull() | F.col("ano_lancamento").isNull(),
        "ano_lancamento_valido": F.col("ano_lancamento").isNotNull() & ~F.col("ano_lancamento").between(1800, year + 5),
        "nota_imdb_valida": F.col("nota_imdb").isNotNull() & ~F.col("nota_imdb").between(0, 10),
    }
    non_negative = (
        "duracao_minutos", "quantidade_avaliacoes", "orcamento_usd",
        "bilheteria_eua_canada_usd", "bilheteria_mundial_usd",
        "bilheteria_abertura_eua_canada_usd",
    )
    rules.update({f"{name}_nao_negativo": F.col(name).isNotNull() & (F.col(name) < 0) for name in non_negative})
    for name, condition in rules.items():
        count = _violations(df, condition)
        if count:
            raise DataQualityError(f"{name}: {count} violação(ões); corrija a fonte ou a transformação")

    duplicate_ids = df.groupBy("id_filme").count().where(F.col("count") > 1).count()
    if duplicate_ids:
        raise DataQualityError(f"id_filme_unico: {duplicate_ids} chave(s) duplicada(s)")
    duplicate_business_keys = (
        df.groupBy("titulo", "ano_lancamento", F.coalesce("diretor", F.lit("")))
        .count().where(F.col("count") > 1).count()
    )
    if duplicate_business_keys:
        raise DataQualityError(f"chave_negocio_unica: {duplicate_business_keys} chave(s) duplicada(s)")

    typed = [field.name for field in SILVER_SCHEMA if field.name not in {"id_filme", "titulo", "sinopse", "diretor", "roteirista", "generos", "classificacao_indicativa", "arquivo_origem"}]
    values = df.agg(*[F.sum(F.col(name).isNull().cast("long")).alias(name) for name in typed]).first().asDict()
    return QualityMetrics(row_count=row_count, null_counts={name: int(value) for name, value in values.items()})

