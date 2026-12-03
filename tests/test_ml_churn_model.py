"""Tests for temporal churn modeling helpers."""

import os
import sys
from datetime import date, timedelta

import pytest

from src.ml_churn_model import (
    build_temporal_churn_dataset,
    prepare_churn_automl_data,
    split_churn_data,
    train_churn_random_forest,
)


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        pyspark.sql.SparkSession.Builder()
        .master("local[2]")
        .appName("temporal-churn-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def fact(spark):
    rows = []
    start = date(2020, 1, 1)
    for user_number in range(16):
        user = f"user-{user_number:02}"
        if user_number < 8:
            last_day = 1_200
        elif user_number < 12:
            last_day = 600
        else:
            last_day = 960
        day = 0
        while day <= last_day:
            event_date = start + timedelta(days=day)
            rows.append(
                (
                    f"{user}-{day}",
                    event_date.isoformat(),
                    user,
                    5.0 + (user_number % 5),
                    20 + user_number,
                    1,
                )
            )
            day += 60
    return spark.createDataFrame(
        rows,
        [
            "interaccion_id",
            "dim_tiempo_key",
            "dim_usuario_key",
            "rating_pelicula",
            "longitud_comentario",
            "cantidad",
        ],
    )


def test_forward_label_is_not_derived_from_current_recency(spark, fact):
    dataset = build_temporal_churn_dataset(
        spark, fact, lookback_days=180, horizon_days=90, step_days=90
    )

    churn_with_recent_activity = dataset.filter(
        "churn = 1 AND recency <= 90"
    ).limit(1).count()
    assert churn_with_recent_activity == 1
    assert set(dataset.columns) == {
        "dim_usuario_key",
        "snapshot_date",
        "recency",
        "frequency",
        "rating_promedio",
        "engagement",
        "churn",
    }


def test_automl_data_excludes_identifiers_and_snapshot_date(spark, fact):
    dataset = build_temporal_churn_dataset(
        spark, fact, lookback_days=180, horizon_days=90, step_days=90
    )
    prepared = prepare_churn_automl_data(dataset)

    assert prepared["record_count"] == dataset.count()
    assert prepared["feature_columns"] == [
        "recency",
        "frequency",
        "rating_promedio",
        "engagement",
    ]
    assert set(prepared["data"].columns) == {
        "recency",
        "frequency",
        "rating_promedio",
        "engagement",
        "churn",
    }
    assert prepared["class_counts"][0] > 0
    assert prepared["class_counts"][1] > 0


def test_temporal_split_keeps_latest_dates_for_test_and_trains_model(spark, fact):
    dataset = build_temporal_churn_dataset(
        spark, fact, lookback_days=180, horizon_days=90, step_days=90
    )
    train, test, split_date = split_churn_data(dataset, test_fraction=0.20)

    assert train.agg({"snapshot_date": "max"}).first()[0] < split_date
    assert test.agg({"snapshot_date": "min"}).first()[0] >= split_date
    assert {
        row["churn"] for row in train.select("churn").distinct().collect()
    } == {0, 1}
    assert {
        row["churn"] for row in test.select("churn").distinct().collect()
    } == {0, 1}

    result = train_churn_random_forest(
        spark, dataset, test_fraction=0.20, num_trees=5, max_depth=3
    )
    assert result["train_count"] == train.count()
    assert result["test_count"] == test.count()
    assert set(result["metrics"]) == {
        "accuracy",
        "weightedPrecision",
        "weightedRecall",
        "f1",
    }
    assert len(result["confusion_matrix"]) == 4
    assert set(result["feature_importance"]) == {
        "recency",
        "frequency",
        "rating_promedio",
        "engagement",
    }
