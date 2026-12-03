"""Tests for Hyperflix's Databricks AutoML helpers."""

import os
import sys

import pytest

from src.ml_movie_automl import (
    evaluate_category_predictions,
    prepare_movie_automl_data,
    run_databricks_automl,
)
from src.spark_jobs import SparkJobError


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        pyspark.sql.SparkSession.Builder()
        .master("local[2]")
        .appName("movie-automl-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_automl_dataset_keeps_only_phase2_features_and_target(spark):
    source = spark.createDataFrame(
        [
            ("id-1", "Film 1", 8.2, 1.0, 100.0, 10.0, "Alta", 1.0),
            ("id-2", "Film 2", 7.5, 2.0, 110.0, 11.0, "Alta", 1.0),
            ("id-3", "Film 3", 5.0, float("nan"), 50.0, 0.0, "Baja", 0.0),
            ("id-4", "Film 4", 6.2, 3.0, 70.0, 1.0, "Baja", 0.0),
        ],
        [
            "movie_id",
            "title",
            "imdb_rating",
            "year",
            "runtime",
            "num_mflix_comments",
            "rating_category",
            "label",
        ],
    )
    prepared = prepare_movie_automl_data(source)

    assert prepared["record_count"] == 4
    assert prepared["feature_columns"] == [
        "year",
        "runtime",
        "num_mflix_comments",
    ]
    assert set(prepared["data"].columns) == {
        "year",
        "runtime",
        "num_mflix_comments",
        "rating_category",
    }
    assert prepared["class_counts"] == {"Alta": 2, "Baja": 2}
    null_value = prepared["data"].filter("rating_category = 'Baja'").first()["year"]
    assert null_value is None
    subset = prepare_movie_automl_data(
        source, feature_columns=["year", "runtime"]
    )
    assert subset["feature_columns"] == ["year", "runtime"]
    assert set(subset["data"].columns) == {"year", "runtime", "rating_category"}


def test_automl_evaluation_calculates_metrics_and_confusion(spark):
    predictions = spark.createDataFrame(
        [
            ("Alta", "Alta"),
            ("Alta", "Baja"),
            ("Baja", "Baja"),
            ("Baja", "Baja"),
        ],
        ["rating_category", "prediction_automl"],
    )
    result = evaluate_category_predictions(predictions)

    assert result["record_count"] == 4
    assert result["metrics"]["accuracy"] == 0.75
    assert result["class_metrics"]["Alta"]["recall"] == 0.5
    assert result["class_metrics"]["Baja"]["recall"] == 1.0
    assert result["confusion_matrix"] == [
        {"real": "Alta", "predicha": "Alta", "cantidad": 1},
        {"real": "Alta", "predicha": "Baja", "cantidad": 1},
        {"real": "Baja", "predicha": "Alta", "cantidad": 0},
        {"real": "Baja", "predicha": "Baja", "cantidad": 2},
    ]


def test_automl_rejects_too_short_timeout(spark):
    source = spark.createDataFrame(
        [("Alta", 1.0)],
        ["rating_category", "year"],
    )
    with pytest.raises(SparkJobError, match="al menos 5"):
        run_databricks_automl(source, timeout_minutes=4)
