"""Databricks AutoML helpers for the Hyperflix movie-rating task."""

from __future__ import annotations

from typing import Any, Optional

from src.ml_movie_classifier import FEATURE_CANDIDATES
from src.spark_jobs import SparkJobError

TARGET_COLUMN = "rating_category"


def prepare_movie_automl_data(
    dataset,
    *,
    feature_columns: Optional[list[str]] = None,
) -> dict[str, Any]:
    """Keep only Fase 2 predictors and the target, with missing values as NULL."""
    try:
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise SparkJobError("PySpark no esta instalado") from exc

    if feature_columns is None:
        selected_feature_columns = [
            name for name in FEATURE_CANDIDATES if name in dataset.columns
        ]
    else:
        if len(set(feature_columns)) != len(feature_columns):
            raise SparkJobError("La lista de features de AutoML contiene duplicados")
        unsupported = set(feature_columns).difference(FEATURE_CANDIDATES)
        if unsupported:
            raise SparkJobError(
                "Features fuera del modelo Fase 2: " + ", ".join(sorted(unsupported))
            )
        missing_features = set(feature_columns).difference(dataset.columns)
        if missing_features:
            raise SparkJobError(
                "Faltan features del modelo Fase 2: "
                + ", ".join(sorted(missing_features))
            )
        selected_feature_columns = list(feature_columns)
    if len(selected_feature_columns) < 2:
        raise SparkJobError("AutoML requiere al menos dos features de la Fase 2")
    if TARGET_COLUMN not in dataset.columns:
        raise SparkJobError(f"Falta la variable objetivo {TARGET_COLUMN}")

    selected_features = []
    for name in selected_feature_columns:
        value = F.col(name).cast("double")
        selected_features.append(
            F.when(value.isNull() | F.isnan(value), F.lit(None).cast("double"))
            .otherwise(value)
            .alias(name)
        )
    automl_data = dataset.select(
        *selected_features,
        F.col(TARGET_COLUMN).cast("string").alias(TARGET_COLUMN),
    )
    automl_data = automl_data.filter(F.col(TARGET_COLUMN).isNotNull())

    class_counts = {
        row[TARGET_COLUMN]: int(row["count"])
        for row in automl_data.groupBy(TARGET_COLUMN).count().collect()
    }
    if set(class_counts) != {"Alta", "Baja"} or min(class_counts.values()) < 2:
        raise SparkJobError(
            "AutoML requiere ambas clases y al menos dos filas por categoria"
        )

    return {
        "data": automl_data,
        "feature_columns": selected_feature_columns,
        "class_counts": class_counts,
        "record_count": automl_data.count(),
    }


def run_databricks_automl(
    train_data,
    *,
    target_col: str = TARGET_COLUMN,
    timeout_minutes: int = 30,
    experiment_name: Optional[str] = None,
):
    """Start Databricks AutoML classification; requires Databricks Runtime ML."""
    if timeout_minutes < 5:
        raise SparkJobError("timeout_minutes debe ser al menos 5")
    if target_col not in train_data.columns:
        raise SparkJobError(f"Falta la variable objetivo {target_col}")
    try:
        from databricks import automl
    except ImportError as exc:
        raise SparkJobError(
            "Databricks AutoML no esta disponible en este entorno. "
            "Ejecute en un Databricks Runtime for Machine Learning compatible "
            "o use la alternativa de AutoML desde la interfaz."
        ) from exc

    options: dict[str, Any] = {
        "target_col": target_col,
        "primary_metric": "f1",
        "timeout_minutes": timeout_minutes,
    }
    if experiment_name:
        options["experiment_name"] = experiment_name
    return automl.classify(train_data, **options)


def evaluate_category_predictions(
    predictions,
    *,
    actual_col: str = TARGET_COLUMN,
    predicted_col: str = "prediction_automl",
) -> dict[str, Any]:
    """Calculate binary/multiclass metrics from Spark-aggregated confusion counts."""
    if actual_col not in predictions.columns or predicted_col not in predictions.columns:
        raise SparkJobError("Faltan columnas de clase real o predicha")

    rows = (
        predictions.groupBy(actual_col, predicted_col)
        .count()
        .orderBy(actual_col, predicted_col)
        .collect()
    )
    confusion_counts = {
        (row[actual_col], row[predicted_col]): int(row["count"])
        for row in rows
    }
    classes = sorted(
        {
            value
            for pair in confusion_counts
            for value in pair
            if value is not None
        }
    )
    if set(classes) != {"Alta", "Baja"}:
        raise SparkJobError("Las predicciones deben contener las clases Alta y Baja")

    supports = {
        category: sum(
            confusion_counts.get((category, predicted), 0) for predicted in classes
        )
        for category in classes
    }
    per_class: dict[str, dict[str, float]] = {}
    for category in classes:
        true_positive = confusion_counts.get((category, category), 0)
        false_positive = sum(
            confusion_counts.get((actual, category), 0)
            for actual in classes
            if actual != category
        )
        false_negative = sum(
            confusion_counts.get((category, predicted), 0)
            for predicted in classes
            if predicted != category
        )
        precision = (
            true_positive / (true_positive + false_positive)
            if true_positive + false_positive
            else 0.0
        )
        recall = (
            true_positive / (true_positive + false_negative)
            if true_positive + false_negative
            else 0.0
        )
        f1 = (
            2 * precision * recall / (precision + recall)
            if precision + recall
            else 0.0
        )
        per_class[category] = {
            "precision": precision,
            "recall": recall,
            "f1": f1,
            "support": supports[category],
        }

    total = sum(supports.values())
    accuracy = (
        sum(confusion_counts.get((category, category), 0) for category in classes)
        / total
        if total
        else 0.0
    )
    metrics = {
        "accuracy": accuracy,
        "weightedPrecision": sum(
            per_class[category]["precision"] * supports[category]
            for category in classes
        )
        / total,
        "weightedRecall": sum(
            per_class[category]["recall"] * supports[category]
            for category in classes
        )
        / total,
        "weightedF1": sum(
            per_class[category]["f1"] * supports[category]
            for category in classes
        )
        / total,
    }
    confusion = [
        {
            "real": actual,
            "predicha": predicted,
            "cantidad": confusion_counts.get((actual, predicted), 0),
        }
        for actual in classes
        for predicted in classes
    ]
    return {
        "metrics": metrics,
        "class_metrics": per_class,
        "confusion_matrix": confusion,
        "record_count": total,
    }


def predict_with_automl_model(spark, model_uri: str, test_features, feature_columns: list[str]):
    """Apply the AutoML MLflow pyfunc model to a Spark test DataFrame."""
    try:
        import mlflow.pyfunc
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise SparkJobError(
            "Se requieren MLflow y PySpark para inferencia distribuida"
        ) from exc
    if not model_uri:
        raise SparkJobError("El trial ganador no proporciono model_path")
    missing = set(feature_columns).difference(test_features.columns)
    if missing:
        raise SparkJobError("Faltan features para inferencia: " + ", ".join(sorted(missing)))

    predictor = mlflow.pyfunc.spark_udf(
        spark,
        model_uri=model_uri,
        result_type="string",
    )
    scored = test_features.withColumn(
        "prediction_automl",
        predictor(*[F.col(name) for name in feature_columns]),
    )
    return scored
