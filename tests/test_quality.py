from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from movies_pipeline.quality import DataQualityError, validate_silver
from movies_pipeline.silver import SILVER_SCHEMA


def test_quality_rejects_empty_dataset(spark) -> None:
    df = spark.createDataFrame([], SILVER_SCHEMA)
    with pytest.raises(DataQualityError, match="dataset_nao_vazio"):
        validate_silver(df)

