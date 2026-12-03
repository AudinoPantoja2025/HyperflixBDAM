"""Random Forest classifier for movie rating categories with Spark MLlib."""

from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import shutil
import sys
from typing import Any, Optional

from src.spark_jobs import SparkJobError, create_spark_session, latest_parquet

RATING_THRESHOLD_DEFAULT = 7.0
FEATURE_CANDIDATES = ("year", "runtime", "imdb_votes", "num_mflix_comments")
LABEL_COLUMN = "label"
FEATURES_COLUMN = "features"


def _validate_local_model_output(model_output_root: Optional[str | Path]) -> None:
    """Fail early when native Spark model persistence cannot work on Windows."""
    if model_output_root is None or os.name != "nt":
        return

    root = str(model_output_root)
    if root.startswith(("dbfs:/", "s3://", "abfss://", "/Volumes/")):
        return

    hadoop_home = os.environ.get("HADOOP_HOME")
    winutils = (
        Path(hadoop_home) / "bin" / "winutils.exe"
        if hadoop_home
        else None
    )
    if (winutils is None or not winutils.is_file()) and not shutil.which("winutils.exe"):
        raise SparkJobError(
            "No se puede persistir el modelo Spark localmente en Windows: "
            "HADOOP_HOME/bin/winutils.exe no esta configurado. "
            "Configure HADOOP_HOME con una instalacion Hadoop compatible y "
            "winutils.exe, o entrene/evalue sin --model-output y persista el "
            "modelo desde Databricks en el Volume."
        )


def _read_movies(spark, movies):
    return movies if hasattr(movies, "columns") else spark.read.parquet(str(movies))


def prepare_movie_classification_data(
    spark,
    movies,
    rating_threshold: float = RATING_THRESHOLD_DEFAULT,
):
    """Normalize movie fields and define a binary IMDb-rating classification.

    The label is ``Alta`` (1.0) for IMDb rating >= threshold and ``Baja``
    (0.0) otherwise. ``imdb_rating`` is never included among the features.
    """
    try:
        from pyspark.sql import functions as F
        from pyspark.sql.types import MapType, StructType
    except ImportError as exc:
        raise SparkJobError("PySpark no esta instalado") from exc

    if not 0.0 < rating_threshold <= 10.0:
        raise SparkJobError("rating_threshold debe ser mayor que 0 y menor o igual a 10")

    source = _read_movies(spark, movies)
    columns = set(source.columns)

    imdb_type = source.schema["imdb"].dataType if "imdb" in columns else None
    imdb_is_map = isinstance(imdb_type, MapType)

    def numeric_source(normalized: str, nested: str, map_key: str) -> Optional[str]:
        if normalized in columns:
            return normalized
        if (
            isinstance(imdb_type, StructType)
            and "." in nested
            and nested.split(".", 1)[1] in imdb_type.fieldNames()
        ):
            return nested
        if imdb_is_map and normalized == "imdb_votes":
            return f"imdb_map:{map_key}"
        return None

    if "imdb_rating" in columns:
        rating_source = "imdb_rating"
    elif "imdb" in columns:
        if isinstance(imdb_type, StructType) and "rating" in imdb_type.fieldNames():
            rating_source = "imdb.rating"
        elif imdb_is_map:
            rating_source = "imdb_map:rating"
        else:
            raise SparkJobError("El campo imdb no contiene imdb.rating")
    else:
        raise SparkJobError("La coleccion movies no contiene imdb_rating ni imdb.rating")

    id_source = "movie_id" if "movie_id" in columns else "_id" if "_id" in columns else None
    if id_source is None:
        raise SparkJobError("La coleccion movies requiere movie_id o _id para deduplicar")

    sources = {
        "year": numeric_source("year", "year", "year"),
        "runtime": numeric_source("runtime", "runtime", "runtime"),
        "imdb_votes": numeric_source("imdb_votes", "imdb.votes", "votes"),
        "num_mflix_comments": numeric_source(
            "num_mflix_comments", "num_mflix_comments", "num_mflix_comments"
        ),
    }
    available_features = [
        feature for feature in FEATURE_CANDIDATES if sources[feature] is not None
    ]
    if len(available_features) < 2:
        raise SparkJobError(
            "Se requieren al menos dos caracteristicas numericas entre "
            + ", ".join(FEATURE_CANDIDATES)
        )

    def safe_double(source_name: str):
        if source_name.startswith("imdb_map:"):
            field_name = source_name.split(":", 1)[1]
            return F.expr(
                f"try_cast(element_at(`imdb`, '{field_name}') AS DOUBLE)"
            )
        quoted = ".".join(f"`{part}`" for part in source_name.split("."))
        return F.expr(f"try_cast({quoted} AS DOUBLE)")

    selected = [
        F.col(id_source).cast("string").alias("movie_id"),
        safe_double(rating_source).alias("imdb_rating"),
    ]
    for name in available_features:
        source_name = sources[name]
        if source_name is not None:
            selected.append(safe_double(source_name).alias(name))
    if "title" in columns:
        selected.append(F.col("title").cast("string").alias("title"))

    cleaned = (
        source.select(*selected)
        .filter(F.col("movie_id").isNotNull() & (F.col("movie_id") != ""))
        .dropDuplicates(["movie_id"])
    )
    rating = F.col("imdb_rating")
    valid_rating = (
        rating.isNotNull()
        & ~F.isnan(rating)
        & (rating >= F.lit(0.0))
        & (rating <= F.lit(10.0))
    )
    cleaned = cleaned.filter(valid_rating)

    for feature in available_features:
        value = F.col(feature)
        valid = (
            value.isNotNull()
            & ~F.isnan(value)
            & (F.abs(value) < F.lit(float("inf")))
        )
        if feature in ("imdb_votes", "num_mflix_comments"):
            valid = valid & (value >= F.lit(0.0))
        if feature == "runtime":
            valid = valid & (value > F.lit(0.0))
        if feature == "year":
            valid = valid & (value >= F.lit(1888.0)) & (
                value <= F.lit(float(datetime.now().year + 1))
            )
        cleaned = cleaned.withColumn(
            feature,
            F.when(valid, value).otherwise(F.lit(float("nan"))),
        )

    high_rating = F.col("imdb_rating") >= F.lit(float(rating_threshold))
    return (
        cleaned.withColumn(
            "rating_category",
            F.when(high_rating, F.lit("Alta")).otherwise(F.lit("Baja")),
        )
        .withColumn(
            LABEL_COLUMN,
            F.when(high_rating, F.lit(1.0)).otherwise(F.lit(0.0)),
        )
        .select(
            "movie_id",
            *[c for c in ("title",) if c in cleaned.columns],
            "imdb_rating",
            "rating_category",
            LABEL_COLUMN,
            *available_features,
        )
    )


def split_movie_data(
    dataset,
    test_fraction: float = 0.30,
    seed: int = 42,
):
    """Create reproducible, approximately stratified Spark train/test splits."""
    if not 0.0 < test_fraction < 1.0:
        raise SparkJobError("test_fraction debe estar entre 0 y 1")
    classes = [row[LABEL_COLUMN] for row in dataset.select(LABEL_COLUMN).distinct().collect()]
    if len(classes) != 2:
        raise SparkJobError(
            "El dataset debe tener ambas clases (Alta y Baja) para entrenar y evaluar"
        )

    test = dataset.stat.sampleBy(
        LABEL_COLUMN,
        {float(label): test_fraction for label in classes},
        seed,
    )
    train = dataset.join(test.select("movie_id"), on="movie_id", how="left_anti")

    train_classes = {
        float(row[LABEL_COLUMN])
        for row in train.select(LABEL_COLUMN).distinct().collect()
    }
    test_classes = {
        float(row[LABEL_COLUMN])
        for row in test.select(LABEL_COLUMN).distinct().collect()
    }
    expected_classes = {float(label) for label in classes}
    if train_classes != expected_classes or test_classes != expected_classes:
        raise SparkJobError(
            "La division no dejo ambas clases en entrenamiento y prueba. "
            "Se requieren mas peliculas validas en cada categoria."
        )
    return train, test


def _build_pipeline(feature_columns: list[str], num_trees: int, max_depth: int, seed: int):
    try:
        from pyspark.ml import Pipeline
        from pyspark.ml.classification import RandomForestClassifier
        from pyspark.ml.feature import Imputer, VectorAssembler
    except ImportError as exc:
        raise SparkJobError("PySpark MLlib no esta disponible") from exc

    imputed_columns = [f"{name}_imputed" for name in feature_columns]
    imputer = Imputer(
        inputCols=feature_columns,
        outputCols=imputed_columns,
        strategy="median",
        missingValue=float("nan"),
    )
    assembler = VectorAssembler(
        inputCols=imputed_columns,
        outputCol=FEATURES_COLUMN,
        handleInvalid="error",
    )
    classifier = RandomForestClassifier(
        labelCol=LABEL_COLUMN,
        featuresCol=FEATURES_COLUMN,
        predictionCol="prediction",
        numTrees=num_trees,
        maxDepth=max_depth,
        seed=seed,
    )
    return Pipeline(stages=[imputer, assembler, classifier])


def evaluate_movie_rating_model(model, test_data) -> dict[str, Any]:
    """Evaluate an already-fitted Fase 2 model on an independent test frame."""
    try:
        from pyspark.ml.evaluation import MulticlassClassificationEvaluator
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise SparkJobError("PySpark MLlib no esta disponible") from exc

    predictions = model.transform(test_data).withColumn(
        "prediction_category",
        F.when(F.col("prediction") == 1.0, F.lit("Alta")).otherwise(F.lit("Baja")),
    )
    metrics: dict[str, float] = {}
    for metric in ("accuracy", "weightedPrecision", "weightedRecall", "f1"):
        evaluator = MulticlassClassificationEvaluator(
            labelCol=LABEL_COLUMN,
            predictionCol="prediction",
            metricName=metric,
        )
        metrics[metric] = float(evaluator.evaluate(predictions))

    class_metrics = {}
    for label, category in ((0.0, "Baja"), (1.0, "Alta")):
        class_metrics[category] = {}
        for metric in ("precisionByLabel", "recallByLabel"):
            evaluator = MulticlassClassificationEvaluator(
                labelCol=LABEL_COLUMN,
                predictionCol="prediction",
                metricName=metric,
                metricLabel=label,
            )
            class_metrics[category][metric] = float(evaluator.evaluate(predictions))

    confusion_rows = (
        predictions.groupBy(LABEL_COLUMN, "prediction")
        .count()
        .orderBy(LABEL_COLUMN, "prediction")
        .collect()
    )
    confusion = [
        {
            "real": "Alta" if row[LABEL_COLUMN] == 1.0 else "Baja",
            "predicha": "Alta" if row["prediction"] == 1.0 else "Baja",
            "cantidad": int(row["count"]),
        }
        for row in confusion_rows
    ]
    return {
        "predictions": predictions,
        "metrics": metrics,
        "class_metrics": class_metrics,
        "confusion_matrix": confusion,
    }


def train_movie_rating_classifier(
    spark,
    movies,
    rating_threshold: float = RATING_THRESHOLD_DEFAULT,
    test_fraction: float = 0.30,
    seed: int = 42,
    num_trees: int = 50,
    max_depth: int = 5,
    model_output_root: Optional[str | Path] = None,
) -> dict[str, Any]:
    """Train and evaluate the movie-rating Random Forest using Spark only."""
    _validate_local_model_output(model_output_root)
    if num_trees < 1:
        raise SparkJobError("num_trees debe ser positivo")
    if max_depth < 1:
        raise SparkJobError("max_depth debe ser positivo")

    dataset = prepare_movie_classification_data(
        spark, movies, rating_threshold=rating_threshold
    )
    class_counts = {
        row["rating_category"]: int(row["count"])
        for row in dataset.groupBy("rating_category").count().collect()
    }
    if set(class_counts) != {"Alta", "Baja"}:
        raise SparkJobError(
            "No se puede entrenar: la regla de rating produjo una sola clase"
        )

    train_data, test_data = split_movie_data(
        dataset, test_fraction=test_fraction, seed=seed
    )
    from pyspark.sql import functions as F

    feature_columns = [
        name
        for name in FEATURE_CANDIDATES
        if name in train_data.columns
        and train_data.filter(
            train_data[name].isNotNull()
            & ~F.isnan(train_data[name])
        ).limit(1).count()
    ]
    if len(feature_columns) < 2:
        raise SparkJobError(
            "El conjunto de entrenamiento no contiene dos caracteristicas con "
            "valores observados"
        )
    missing_feature_counts = dataset.agg(
        *[
            F.sum(
                F.when(
                    F.col(name).isNull() | F.isnan(F.col(name)),
                    F.lit(1),
                ).otherwise(F.lit(0))
            ).alias(name)
            for name in feature_columns
        ]
    ).first().asDict()

    def class_support(frame) -> dict[str, int]:
        return {
            "Alta" if row[LABEL_COLUMN] == 1.0 else "Baja": int(row["count"])
            for row in frame.groupBy(LABEL_COLUMN).count().collect()
        }

    pipeline = _build_pipeline(feature_columns, num_trees, max_depth, seed)
    model = pipeline.fit(train_data)
    evaluation = evaluate_movie_rating_model(model, test_data)
    predictions = evaluation["predictions"]
    train_count = train_data.count()
    test_count = test_data.count()

    model_path = None
    if model_output_root is not None:
        run_id = datetime.now().strftime("run_%Y%m%d_%H%M%S")
        model_path = str(Path(model_output_root) / "movie_rating_rf" / run_id)
        model.write().save(model_path)

    return {
        "model": model,
        "dataset": dataset,
        "train_data": train_data,
        "test_data": test_data,
        "predictions": predictions,
        "metrics": evaluation["metrics"],
        "class_metrics": evaluation["class_metrics"],
        "confusion_matrix": evaluation["confusion_matrix"],
        "class_counts": class_counts,
        "train_class_counts": class_support(train_data),
        "test_class_counts": class_support(test_data),
        "missing_feature_counts": {
            name: int(count or 0)
            for name, count in missing_feature_counts.items()
        },
        "train_count": train_count,
        "test_count": test_count,
        "feature_columns": feature_columns,
        "rating_threshold": rating_threshold,
        "model_path": model_path,
    }


def load_movie_rating_model(model_path: str | Path):
    """Load a persisted Spark PipelineModel."""
    try:
        from pyspark.ml import PipelineModel
    except ImportError as exc:
        raise SparkJobError("PySpark MLlib no esta disponible") from exc
    return PipelineModel.load(str(model_path))


def save_evaluation_report(
    results_root: str | Path,
    source: str | Path,
    result: dict[str, Any],
    *,
    threshold: float,
    test_fraction: float,
    seed: int,
    num_trees: int,
    max_depth: int,
) -> Path:
    """Write a compact, human-readable evaluation JSON without Hadoop."""
    now = datetime.now().astimezone()
    run_id = now.strftime("run_%Y%m%d_%H%M%S_%f")
    report_dir = (
        Path(results_root)
        / "MOVIE_RATING_RF"
        / f"ingestion_date={now:%Y-%m-%d}"
        / run_id
    )
    report_path = report_dir / "evaluation.json"
    report_dir.mkdir(parents=True, exist_ok=False)

    classifier = result["model"].stages[-1]
    feature_importance = {
        feature: float(value)
        for feature, value in zip(
            result["feature_columns"],
            classifier.featureImportances.toArray(),
        )
    }
    report = {
        "generated_at": now.isoformat(),
        "source": str(source),
        "target_definition": {
            "rating_column": "imdb_rating",
            "threshold": threshold,
            "high_label": "Alta",
            "low_label": "Baja",
        },
        "configuration": {
            "test_fraction": test_fraction,
            "seed": seed,
            "num_trees": num_trees,
            "max_depth": max_depth,
        },
        "features": result["feature_columns"],
        "class_counts": result["class_counts"],
        "train_class_counts": result["train_class_counts"],
        "test_class_counts": result["test_class_counts"],
        "train_records": result["train_count"],
        "test_records": result["test_count"],
        "imputed_missing_values": result["missing_feature_counts"],
        "metrics": result["metrics"],
        "metrics_by_class": result["class_metrics"],
        "confusion_matrix": result["confusion_matrix"],
        "feature_importance": feature_importance,
        "model_path": result["model_path"],
    }
    try:
        report_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
            encoding="utf-8",
        )
    except OSError as exc:
        raise SparkJobError(
            f"No se pudo escribir el reporte de evaluacion en {report_path}: {exc}"
        ) from exc
    return report_path


def main(args=None) -> int:
    parser = argparse.ArgumentParser(
        description="Entrena un Random Forest para clasificar ratings de peliculas"
    )
    parser.add_argument("--root", default="data_lake", help="Raiz del Data Lake local")
    parser.add_argument("--master", default="local[2]", help="Spark master")
    parser.add_argument("--threshold", type=float, default=RATING_THRESHOLD_DEFAULT)
    parser.add_argument("--test-fraction", type=float, default=0.30)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--num-trees", type=int, default=50)
    parser.add_argument("--max-depth", type=int, default=5)
    parser.add_argument(
        "--model-output",
        default=None,
        help="Directorio base opcional para persistir una version del modelo",
    )
    parser.add_argument(
        "--results-output",
        default=None,
        help="Directorio para reportes JSON (default: <root>/spark_curated)",
    )
    options = parser.parse_args(args)

    spark = None
    try:
        _validate_local_model_output(options.model_output)
        source = latest_parquet(Path(options.root) / "processed" / "movies")
        spark = create_spark_session("Hyperflix-MovieRating-RandomForest", options.master)
        movies = spark.read.parquet(str(source))
        result = train_movie_rating_classifier(
            spark,
            movies,
            rating_threshold=options.threshold,
            test_fraction=options.test_fraction,
            seed=options.seed,
            num_trees=options.num_trees,
            max_depth=options.max_depth,
            model_output_root=options.model_output,
        )
        print(f"Fuente: {source}")
        print(f"Peliculas por categoria: {result['class_counts']}")
        print(
            "Particion: train={train_count}, test={test_count}".format(**result)
        )
        print(f"Caracteristicas: {result['feature_columns']}")
        print(f"Metricas: {result['metrics']}")
        print(f"Metricas por categoria: {result['class_metrics']}")
        print(f"Matriz de confusion: {result['confusion_matrix']}")
        if result["model_path"]:
            print(f"Modelo persistido en: {result['model_path']}")
        report_root = options.results_output or str(Path(options.root) / "spark_curated")
        report_path = save_evaluation_report(
            report_root,
            source,
            result,
            threshold=options.threshold,
            test_fraction=options.test_fraction,
            seed=options.seed,
            num_trees=options.num_trees,
            max_depth=options.max_depth,
        )
        print(f"Reporte de evaluacion guardado en: {report_path}")
        print("Entrenamiento y evaluacion completados.")
        return 0
    except SparkJobError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
