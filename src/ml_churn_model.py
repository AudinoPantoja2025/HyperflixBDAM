"""Temporal churn dataset and Spark MLlib model for audience activity."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from src.spark_jobs import SparkJobError

RFA_FEATURE_COLUMNS = (
    "recency",
    "frequency",
    "rating_promedio",
    "engagement",
)
CHURN_TARGET_COLUMN = "churn"
SNAPSHOT_COLUMN = "snapshot_date"
USER_COLUMN = "dim_usuario_key"


def build_temporal_churn_dataset(
    spark,
    interactions,
    *,
    lookback_days: int = 180,
    horizon_days: int = 90,
    step_days: int = 90,
):
    """Build customer-period rows whose label is observed in a future window.

    Features use only interactions in the lookback window ending at each
    snapshot. Churn is 1 when no interaction occurs during the following
    horizon, avoiding the direct target leakage in a same-snapshot
    ``churn = recency > threshold`` label.
    """
    try:
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise SparkJobError("PySpark no esta instalado") from exc

    if lookback_days < 1 or horizon_days < 1 or step_days < 1:
        raise SparkJobError(
            "lookback_days, horizon_days y step_days deben ser positivos"
        )

    fact = (
        interactions
        if hasattr(interactions, "columns")
        else spark.read.parquet(str(interactions))
    )
    required = {
        "interaccion_id",
        "dim_tiempo_key",
        USER_COLUMN,
        "rating_pelicula",
        "longitud_comentario",
        "cantidad",
    }
    missing = required.difference(fact.columns)
    if missing:
        raise SparkJobError(
            "FACT_INTERACCIONES no contiene columnas requeridas: "
            + ", ".join(sorted(missing))
        )

    base = (
        fact.filter(
            (F.col("cantidad") == 1)
            & F.col("dim_tiempo_key").isNotNull()
            & F.col(USER_COLUMN).isNotNull()
            & (F.col("dim_tiempo_key") != "DESCONOCIDO")
        )
        .select(
            F.col("interaccion_id").cast("string").alias("interaccion_id"),
            F.col(USER_COLUMN).cast("string").alias(USER_COLUMN),
            F.to_date("dim_tiempo_key").alias("event_date"),
            F.col("rating_pelicula").cast("double").alias("rating_pelicula"),
            F.col("longitud_comentario").cast("double").alias("longitud_comentario"),
        )
        .filter(F.col("event_date").isNotNull())
        .withColumn(
            "rating_pelicula",
            F.when(
                F.col("rating_pelicula").isNull()
                | F.isnan("rating_pelicula"),
                F.lit(0.0),
            ).otherwise(F.col("rating_pelicula")),
        )
        .withColumn(
            "longitud_comentario",
            F.when(
                F.col("longitud_comentario").isNull()
                | F.isnan("longitud_comentario"),
                F.lit(0.0),
            ).otherwise(F.col("longitud_comentario")),
        )
    )

    date_range = base.agg(
        F.min("event_date").alias("first_date"),
        F.max("event_date").alias("last_date"),
    ).first()
    if date_range["first_date"] is None or date_range["last_date"] is None:
        raise SparkJobError("FACT_INTERACCIONES no contiene eventos con fecha valida")

    first_date = date_range["first_date"]
    last_date = date_range["last_date"]
    span_days = (last_date - first_date).days
    available_days = span_days - lookback_days - horizon_days
    if available_days < 0:
        raise SparkJobError(
            "El historial no cubre la ventana de observacion y el horizonte "
            "futuro requeridos"
        )
    snapshot_count = available_days // step_days + 1
    calendar = F.broadcast(
        spark.range(snapshot_count).select(
            F.expr(
                "date_add("
                f"DATE '{first_date.isoformat()}', "
                f"CAST({lookback_days} + id * {step_days} AS INT))"
            ).alias(SNAPSHOT_COLUMN)
        )
    )

    events = base.alias("events")
    snapshots = calendar.alias("snapshots")
    historical = events.join(
        snapshots,
        (F.col("events.event_date")
         > F.date_sub(F.col(f"snapshots.{SNAPSHOT_COLUMN}"), lookback_days))
        & (F.col("events.event_date") <= F.col(f"snapshots.{SNAPSHOT_COLUMN}")),
        "inner",
    )
    historical_features = (
        historical.select(
            F.col(f"events.{USER_COLUMN}").alias(USER_COLUMN),
            F.col(f"snapshots.{SNAPSHOT_COLUMN}").alias(SNAPSHOT_COLUMN),
            F.datediff(
                F.col(f"snapshots.{SNAPSHOT_COLUMN}"),
                F.col("events.event_date"),
            ).alias("event_recency"),
            F.col("events.rating_pelicula").alias("rating_pelicula"),
            F.col("events.longitud_comentario").alias("longitud_comentario"),
            F.col("events.interaccion_id").alias("interaccion_id"),
        )
        .groupBy(USER_COLUMN, SNAPSHOT_COLUMN)
        .agg(
            F.min("event_recency").cast("double").alias("recency"),
            F.count("interaccion_id").cast("double").alias("frequency"),
            F.avg("rating_pelicula").alias("rating_promedio"),
            F.avg("longitud_comentario").alias("engagement"),
        )
    )

    events = base.alias("events")
    snapshots = calendar.alias("snapshots")
    future_activity = (
        events.join(
            snapshots,
            (F.col("events.event_date")
             > F.col(f"snapshots.{SNAPSHOT_COLUMN}"))
            & (F.col("events.event_date")
               <= F.date_add(F.col(f"snapshots.{SNAPSHOT_COLUMN}"), horizon_days)),
            "inner",
        )
        .select(
            F.col(f"events.{USER_COLUMN}").alias(USER_COLUMN),
            F.col(f"snapshots.{SNAPSHOT_COLUMN}").alias(SNAPSHOT_COLUMN),
        )
        .dropDuplicates([USER_COLUMN, SNAPSHOT_COLUMN])
        .withColumn("has_future_activity", F.lit(1))
    )

    dataset = (
        historical_features.join(
            future_activity,
            on=[USER_COLUMN, SNAPSHOT_COLUMN],
            how="left",
        )
        .withColumn(
            CHURN_TARGET_COLUMN,
            F.when(F.col("has_future_activity").isNull(), F.lit(1))
            .otherwise(F.lit(0))
            .cast("int"),
        )
        .drop("has_future_activity")
        .select(
            USER_COLUMN,
            SNAPSHOT_COLUMN,
            *RFA_FEATURE_COLUMNS,
            CHURN_TARGET_COLUMN,
        )
    )
    class_counts = {
        int(row[CHURN_TARGET_COLUMN]): int(row["count"])
        for row in dataset.groupBy(CHURN_TARGET_COLUMN).count().collect()
    }
    if set(class_counts) != {0, 1} or min(class_counts.values()) < 2:
        raise SparkJobError(
            "El dataset temporal requiere al menos dos ejemplos de cada clase"
        )
    return dataset


def split_churn_data(dataset, *, test_fraction: float = 0.20):
    """Split by snapshot time, keeping the latest periods as independent test."""
    try:
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise SparkJobError("PySpark no esta instalado") from exc

    if not 0.0 < test_fraction < 1.0:
        raise SparkJobError("test_fraction debe estar entre 0 y 1")
    if SNAPSHOT_COLUMN not in dataset.columns or CHURN_TARGET_COLUMN not in dataset.columns:
        raise SparkJobError("El dataset debe incluir snapshot_date y churn")

    dates = dataset.agg(
        F.min(SNAPSHOT_COLUMN).alias("first_snapshot"),
        F.max(SNAPSHOT_COLUMN).alias("last_snapshot"),
    ).first()
    first_snapshot = dates["first_snapshot"]
    last_snapshot = dates["last_snapshot"]
    if first_snapshot is None or last_snapshot is None or first_snapshot >= last_snapshot:
        raise SparkJobError("Se requieren al menos dos periodos temporales")
    elapsed_days = (last_snapshot - first_snapshot).days
    split_date = first_snapshot + timedelta(
        days=max(1, int(elapsed_days * (1.0 - test_fraction)))
    )
    train_data = dataset.filter(F.col(SNAPSHOT_COLUMN) < F.lit(split_date))
    test_data = dataset.filter(F.col(SNAPSHOT_COLUMN) >= F.lit(split_date))

    def class_counts(frame) -> set[int]:
        return {
            int(row[CHURN_TARGET_COLUMN])
            for row in frame.select(CHURN_TARGET_COLUMN).distinct().collect()
        }

    expected_classes = {0, 1}
    if (
        train_data.limit(1).count() == 0
        or test_data.limit(1).count() == 0
        or class_counts(train_data) != expected_classes
        or class_counts(test_data) != expected_classes
    ):
        raise SparkJobError(
            "La division temporal debe contener ambas clases en train y test; "
            "revise el historial o el test_fraction"
        )
    return train_data, test_data, split_date


def prepare_churn_automl_data(dataset) -> dict[str, Any]:
    """Return only model predictors and the churn target for AutoML."""
    try:
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise SparkJobError("PySpark no esta instalado") from exc

    required = {*RFA_FEATURE_COLUMNS, CHURN_TARGET_COLUMN}
    missing = required.difference(dataset.columns)
    if missing:
        raise SparkJobError(
            "Faltan columnas de entrenamiento: " + ", ".join(sorted(missing))
        )
    automl_data = dataset.select(
        *[F.col(name).cast("double").alias(name) for name in RFA_FEATURE_COLUMNS],
        F.col(CHURN_TARGET_COLUMN).cast("int").alias(CHURN_TARGET_COLUMN),
    )
    class_counts = {
        int(row[CHURN_TARGET_COLUMN]): int(row["count"])
        for row in automl_data.groupBy(CHURN_TARGET_COLUMN).count().collect()
    }
    if set(class_counts) != {0, 1}:
        raise SparkJobError("AutoML requiere ambas clases de churn (0 y 1)")
    return {
        "data": automl_data,
        "feature_columns": list(RFA_FEATURE_COLUMNS),
        "class_counts": class_counts,
        "record_count": sum(class_counts.values()),
    }


def evaluate_churn_predictions(
    predictions,
    *,
    prediction_col: str = "prediction",
) -> dict[str, Any]:
    """Evaluate integer churn predictions against the held-out labels."""
    try:
        from pyspark.ml.evaluation import MulticlassClassificationEvaluator
    except ImportError as exc:
        raise SparkJobError("PySpark MLlib no esta disponible") from exc

    required = {CHURN_TARGET_COLUMN, prediction_col}
    missing = required.difference(predictions.columns)
    if missing:
        raise SparkJobError(
            "Faltan columnas de evaluacion: " + ", ".join(sorted(missing))
        )
    metrics: dict[str, float] = {}
    for metric_name in (
        "accuracy",
        "weightedPrecision",
        "weightedRecall",
        "f1",
    ):
        evaluator = MulticlassClassificationEvaluator(
            labelCol=CHURN_TARGET_COLUMN,
            predictionCol=prediction_col,
            metricName=metric_name,
        )
        metrics[metric_name] = float(evaluator.evaluate(predictions))

    class_metrics = {}
    for label, name in ((0.0, "Activo"), (1.0, "Churn")):
        class_metrics[name] = {}
        for metric_name in ("precisionByLabel", "recallByLabel"):
            evaluator = MulticlassClassificationEvaluator(
                labelCol=CHURN_TARGET_COLUMN,
                predictionCol=prediction_col,
                metricName=metric_name,
                metricLabel=label,
            )
            class_metrics[name][metric_name] = float(
                evaluator.evaluate(predictions)
            )

    counts = {
        (int(row[CHURN_TARGET_COLUMN]), int(row[prediction_col])): int(row["count"])
        for row in predictions.groupBy(CHURN_TARGET_COLUMN, prediction_col)
        .count()
        .collect()
    }
    confusion_matrix = [
        {
            "real": actual,
            "predicha": predicted,
            "cantidad": counts.get((actual, predicted), 0),
        }
        for actual in (0, 1)
        for predicted in (0, 1)
    ]
    return {
        "metrics": metrics,
        "class_metrics": class_metrics,
        "confusion_matrix": confusion_matrix,
        "record_count": sum(counts.values()),
    }


def train_churn_random_forest(
    spark,
    dataset,
    *,
    test_fraction: float = 0.20,
    seed: int = 42,
    num_trees: int = 100,
    max_depth: int = 8,
) -> dict[str, Any]:
    """Train and evaluate a Random Forest on the temporal churn holdout."""
    if num_trees < 1 or max_depth < 1:
        raise SparkJobError("num_trees y max_depth deben ser positivos")
    try:
        from pyspark.ml import Pipeline
        from pyspark.ml.classification import RandomForestClassifier
        from pyspark.ml.feature import Imputer, VectorAssembler
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise SparkJobError("PySpark MLlib no esta disponible") from exc

    training_data, test_data, split_date = split_churn_data(
        dataset, test_fraction=test_fraction
    )
    imputed_columns = [f"{name}_imputed" for name in RFA_FEATURE_COLUMNS]
    pipeline = Pipeline(
        stages=[
            Imputer(
                inputCols=list(RFA_FEATURE_COLUMNS),
                outputCols=imputed_columns,
                strategy="median",
                missingValue=float("nan"),
            ),
            VectorAssembler(
                inputCols=imputed_columns,
                outputCol="features",
                handleInvalid="error",
            ),
            RandomForestClassifier(
                labelCol=CHURN_TARGET_COLUMN,
                featuresCol="features",
                predictionCol="prediction",
                probabilityCol="probability",
                numTrees=num_trees,
                maxDepth=max_depth,
                seed=seed,
            ),
        ]
    )
    model = pipeline.fit(training_data)
    predictions = model.transform(test_data).withColumn(
        "prediction_churn", F.col("prediction").cast("int")
    )
    evaluation = evaluate_churn_predictions(predictions)
    classifier = model.stages[-1]
    feature_importance = {
        feature: float(value)
        for feature, value in zip(
            RFA_FEATURE_COLUMNS, classifier.featureImportances.toArray()
        )
    }
    return {
        "model": model,
        "train_data": training_data,
        "test_data": test_data,
        "predictions": predictions,
        "metrics": evaluation["metrics"],
        "class_metrics": evaluation["class_metrics"],
        "confusion_matrix": evaluation["confusion_matrix"],
        "feature_importance": feature_importance,
        "split_date": split_date,
        "train_count": training_data.count(),
        "test_count": test_data.count(),
    }
