"""Tests for the Spark MLlib movie-rating classifier."""

import json
import os
import sys
from types import SimpleNamespace

import pytest

from src.ml_movie_classifier import (
    _validate_local_model_output,
    prepare_movie_classification_data,
    save_evaluation_report,
    split_movie_data,
    train_movie_rating_classifier,
)
from src.spark_jobs import SparkJobError


def test_model_persistence_preflight_requires_winutils_on_windows(tmp_path, monkeypatch):
    import src.ml_movie_classifier as classifier

    monkeypatch.setattr(classifier.os, "name", "nt")
    monkeypatch.delenv("HADOOP_HOME", raising=False)
    monkeypatch.setattr(classifier.shutil, "which", lambda _: None)

    with pytest.raises(SparkJobError, match="HADOOP_HOME/bin/winutils.exe"):
        _validate_local_model_output(tmp_path / "models")


def test_model_persistence_preflight_accepts_hadoop_winutils(tmp_path, monkeypatch):
    import src.ml_movie_classifier as classifier

    hadoop_home = tmp_path / "hadoop"
    bin_dir = hadoop_home / "bin"
    bin_dir.mkdir(parents=True)
    (bin_dir / "winutils.exe").touch()
    monkeypatch.setattr(classifier.os, "name", "nt")
    monkeypatch.setenv("HADOOP_HOME", str(hadoop_home))
    monkeypatch.setattr(classifier.shutil, "which", lambda _: None)

    _validate_local_model_output(tmp_path / "models")


def test_model_persistence_preflight_allows_databricks_volume_on_windows(
    monkeypatch,
):
    import src.ml_movie_classifier as classifier

    monkeypatch.setattr(classifier.os, "name", "nt")
    _validate_local_model_output(
        "/Volumes/workspace/default/data-lake/models"
    )


def test_save_evaluation_report_writes_metrics_and_configuration(tmp_path):
    class Importances:
        def toArray(self):
            return [0.75, 0.25]

    result = {
        "model": SimpleNamespace(
            stages=[SimpleNamespace(featureImportances=Importances())]
        ),
        "feature_columns": ["runtime", "year"],
        "class_counts": {"Alta": 3, "Baja": 4},
        "train_class_counts": {"Alta": 2, "Baja": 3},
        "test_class_counts": {"Alta": 1, "Baja": 1},
        "train_count": 5,
        "test_count": 2,
        "missing_feature_counts": {"runtime": 1, "year": 0},
        "metrics": {"accuracy": 0.75},
        "class_metrics": {"Alta": {"recallByLabel": 0.5}},
        "confusion_matrix": [{"real": "Alta", "predicha": "Baja", "cantidad": 1}],
        "model_path": None,
    }

    path = save_evaluation_report(
        tmp_path,
        "movies.parquet",
        result,
        threshold=7.0,
        test_fraction=0.3,
        seed=42,
        num_trees=50,
        max_depth=5,
    )
    saved = json.loads(path.read_text(encoding="utf-8"))

    assert path.name == "evaluation.json"
    assert saved["source"] == "movies.parquet"
    assert saved["metrics"]["accuracy"] == 0.75
    assert saved["feature_importance"] == {"runtime": 0.75, "year": 0.25}
    assert saved["configuration"]["seed"] == 42


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        pyspark.sql.SparkSession.Builder()
        .master("local[2]")
        .appName("movie-classifier-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def movies(spark):
    rows = [
        (
            f"movie-{index}",
            f"Film {index}",
            8.0 if index % 2 else 5.0,
            None if index % 13 == 0 else 1980 + index,
            None if index % 11 == 0 else 80.0 + index,
            float(100 + index * 10),
            float(index % 6),
        )
        for index in range(40)
    ]
    return spark.createDataFrame(
        rows,
        [
            "movie_id",
            "title",
            "imdb_rating",
            "year",
            "runtime",
            "imdb_votes",
            "num_mflix_comments",
        ],
    )


def test_prepare_uses_movie_features_without_rating_leakage(spark, movies):
    dataset = prepare_movie_classification_data(spark, movies, rating_threshold=7.0)
    rows = {row["movie_id"]: row.asDict() for row in dataset.collect()}

    assert rows["movie-1"]["rating_category"] == "Alta"
    assert rows["movie-1"]["label"] == 1.0
    assert rows["movie-0"]["rating_category"] == "Baja"
    assert rows["movie-0"]["label"] == 0.0
    assert "imdb_rating" not in (
        "year",
        "runtime",
        "imdb_votes",
        "num_mflix_comments",
    )


def test_prepare_accepts_raw_nested_imdb_fields(spark):
    rows = [
        ("a", "Film A", {"rating": 8.2, "votes": 1500}, 2001, 120, 2),
        ("b", "Film B", {"rating": 5.5, "votes": 300}, 1999, 90, 0),
    ]
    frame = spark.createDataFrame(
        rows,
        [
            "movie_id",
            "title",
            "imdb",
            "year",
            "runtime",
            "num_mflix_comments",
        ],
    )
    dataset = prepare_movie_classification_data(spark, frame)

    assert dataset.count() == 2
    assert "imdb_votes" in dataset.columns
    assert "runtime" in dataset.columns


def test_prepare_rejects_imdb_rating_outside_valid_range(spark):
    frame = spark.createDataFrame(
        [
            ("valid", 8.1, 2000, 100, 500.0, 1),
            ("invalid", 11.0, 2000, 100, 500.0, 1),
        ],
        [
            "movie_id",
            "imdb_rating",
            "year",
            "runtime",
            "imdb_votes",
            "num_mflix_comments",
        ],
    )

    dataset = prepare_movie_classification_data(spark, frame)
    assert [row["movie_id"] for row in dataset.collect()] == ["valid"]


def test_split_is_seeded_stratified_and_disjoint(spark, movies):
    dataset = prepare_movie_classification_data(spark, movies)
    train, test = split_movie_data(dataset, test_fraction=0.30, seed=42)
    train_ids = {row["movie_id"] for row in train.select("movie_id").collect()}
    test_ids = {row["movie_id"] for row in test.select("movie_id").collect()}

    assert train_ids.isdisjoint(test_ids)
    assert abs(test.count() / dataset.count() - 0.30) < 0.15
    assert {row["label"] for row in train.select("label").distinct().collect()} == {0.0, 1.0}
    assert {row["label"] for row in test.select("label").distinct().collect()} == {0.0, 1.0}


def test_training_pipeline_returns_real_metrics_predictions_and_matrix(spark, movies):
    result = train_movie_rating_classifier(
        spark,
        movies,
        test_fraction=0.30,
        seed=42,
        num_trees=10,
        max_depth=4,
    )
    metrics = result["metrics"]

    assert result["train_count"] + result["test_count"] == 40
    assert set(result["feature_columns"]) == {
        "year",
        "runtime",
        "imdb_votes",
        "num_mflix_comments",
    }
    assert "imdb_rating" not in result["feature_columns"]
    assert result["missing_feature_counts"]["year"] > 0
    assert result["missing_feature_counts"]["runtime"] > 0
    assert all(0.0 <= value <= 1.0 for value in metrics.values())
    assert {
        row["predicha"] for row in result["confusion_matrix"]
    } <= {"Alta", "Baja"}
    assert result["predictions"].count() == result["test_count"]


def test_prepare_rejects_rating_threshold_out_of_range(spark, movies):
    with pytest.raises(SparkJobError, match="rating_threshold"):
        prepare_movie_classification_data(spark, movies, rating_threshold=11.0)
