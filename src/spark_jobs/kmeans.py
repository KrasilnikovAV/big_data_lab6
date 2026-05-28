import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, current_timestamp, lit, row_number
from pyspark.sql.window import Window


FEATURE_COLUMNS = [
    "energy_kcal_100g",
    "fat_100g",
    "carbohydrates_100g",
    "sugars_100g",
    "proteins_100g",
    "salt_100g",
]
META_COLUMNS = ["product_name", "brands"]


def build_spark(master, jdbc_jar):
    builder = SparkSession.builder.appName("MySQLKMeans").master(master)
    if jdbc_jar:
        builder = builder.config("spark.jars", jdbc_jar)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run_kmeans(args, mysql):
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    run_id = args.run_id or build_run_id()

    spark = build_spark(args.spark_master, args.jdbc_jar)
    try:
        source_df = mysql.read_table(spark, args.source_table)
        selected_df, clean_df = clean_product_nutrition(source_df, args.source_table)
        rows_before = selected_df.count()
        rows_after_cleaning = clean_df.count()

        training_df = sample_training_rows(clean_df, args.sample_fraction, args.seed)
        rows_for_training = training_df.count()
        if rows_for_training < args.k:
            raise ValueError(f"Need at least {args.k} cleaned rows for KMeans, got {rows_for_training}.")

        model, predictions = train(training_df, args.k, args.seed)
        silhouette = evaluate(predictions)
        cluster_sizes, cluster_means, examples = summarize(predictions)

        model_path = save_local_outputs(output_dir, model, cluster_sizes, cluster_means, examples)
        metrics = write_metrics(
            output_dir=output_dir,
            args=args,
            run_id=run_id,
            rows_before=rows_before,
            rows_after_cleaning=rows_after_cleaning,
            rows_for_training=rows_for_training,
            silhouette=silhouette,
            model_path=model_path,
        )
        upload_results(spark, mysql, args.results_prefix, run_id, metrics, cluster_sizes, cluster_means, examples)
        print_results(args, run_id, model_path, rows_before, rows_after_cleaning, rows_for_training, silhouette,
                      cluster_sizes, cluster_means, examples)
    finally:
        spark.stop()


def clean_product_nutrition(source_df, table_name):
    missing = sorted(set(META_COLUMNS + FEATURE_COLUMNS) - set(source_df.columns))
    if missing:
        raise ValueError(f"MySQL source table '{table_name}' is missing columns: {', '.join(missing)}")

    df = source_df.select(*(META_COLUMNS + FEATURE_COLUMNS))
    for feature in FEATURE_COLUMNS:
        df = df.withColumn(feature, col(feature).cast("double"))

    clean_df = df.dropna(subset=FEATURE_COLUMNS).where(
        (col("energy_kcal_100g") >= 0) &
        (col("energy_kcal_100g") <= 1000) &
        (col("fat_100g") >= 0) &
        (col("fat_100g") <= 100) &
        (col("carbohydrates_100g") >= 0) &
        (col("carbohydrates_100g") <= 100) &
        (col("sugars_100g") >= 0) &
        (col("sugars_100g") <= 100) &
        (col("proteins_100g") >= 0) &
        (col("proteins_100g") <= 100) &
        (col("salt_100g") >= 0) &
        (col("salt_100g") <= 20)
    )
    return df, clean_df


def sample_training_rows(clean_df, sample_fraction, seed):
    if sample_fraction >= 1.0:
        return clean_df
    return clean_df.sample(withReplacement=False, fraction=sample_fraction, seed=seed)


def train(training_df, k, seed):
    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="raw_features"),
        StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True),
        KMeans(k=k, seed=seed, featuresCol="features", predictionCol="cluster_id"),
    ])
    model = pipeline.fit(training_df)
    return model, model.transform(training_df)


def evaluate(predictions):
    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="cluster_id",
        metricName="silhouette",
    )
    return evaluator.evaluate(predictions)


def summarize(predictions):
    cluster_sizes = (
        predictions
        .groupBy("cluster_id")
        .agg(count("*").alias("cluster_count"))
        .orderBy("cluster_id")
    )
    cluster_means = (
        predictions
        .groupBy("cluster_id")
        .agg(
            count("*").alias("cluster_count"),
            *[avg(feature).alias(f"avg_{feature}") for feature in FEATURE_COLUMNS],
        )
        .orderBy("cluster_id")
    )

    window = Window.partitionBy("cluster_id").orderBy("product_name")
    examples = (
        predictions
        .select("cluster_id", "product_name", "brands", *FEATURE_COLUMNS)
        .where(col("product_name").isNotNull())
        .withColumn("example_rank", row_number().over(window))
        .where(col("example_rank") <= 5)
        .orderBy("cluster_id", "example_rank")
    )
    return cluster_sizes, cluster_means, examples


def save_local_outputs(output_dir, model, cluster_sizes, cluster_means, examples):
    model_path = output_dir / "model"
    remove_if_exists(model_path)
    model.write().overwrite().save(str(model_path))

    write_single_csv(cluster_sizes, output_dir / "cluster_sizes")
    write_single_csv(cluster_means, output_dir / "cluster_means")
    write_single_csv(examples, output_dir / "cluster_examples")
    return model_path


def write_metrics(output_dir, args, run_id, rows_before, rows_after_cleaning, rows_for_training, silhouette, model_path):
    metrics = {
        "run_id": run_id,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "mysql_url": args.mysql_url,
        "source_table": args.source_table,
        "results_prefix": args.results_prefix,
        "k": args.k,
        "seed": args.seed,
        "sample_fraction": args.sample_fraction,
        "features": FEATURE_COLUMNS,
        "rows_before_cleaning": rows_before,
        "rows_after_cleaning": rows_after_cleaning,
        "rows_for_training": rows_for_training,
        "silhouette": silhouette,
        "model_path": str(model_path),
    }
    with (output_dir / "metrics.json").open("w", encoding="utf-8") as file:
        json.dump(metrics, file, indent=2)
    return metrics


def upload_results(spark, mysql, results_prefix, run_id, metrics, cluster_sizes, cluster_means, examples):
    mysql.append_table(add_run_columns(cluster_sizes, run_id), f"{results_prefix}cluster_sizes")
    mysql.append_table(add_run_columns(cluster_means, run_id), f"{results_prefix}cluster_means")
    mysql.append_table(add_run_columns(examples, run_id), f"{results_prefix}cluster_examples")

    metrics_df = spark.createDataFrame(
        [(
            metrics["run_id"],
            metrics["source_table"],
            metrics["k"],
            metrics["seed"],
            metrics["sample_fraction"],
            metrics["rows_before_cleaning"],
            metrics["rows_after_cleaning"],
            metrics["rows_for_training"],
            metrics["silhouette"],
            metrics["model_path"],
        )],
        [
            "run_id",
            "source_table",
            "k",
            "seed",
            "sample_fraction",
            "rows_before_cleaning",
            "rows_after_cleaning",
            "rows_for_training",
            "silhouette",
            "model_path",
        ],
    ).withColumn("created_at", current_timestamp())
    mysql.append_table(metrics_df, f"{results_prefix}run_metrics")


def add_run_columns(df, run_id):
    return df.withColumn("run_id", lit(run_id)).withColumn("created_at", current_timestamp())


def print_results(args, run_id, model_path, rows_before, rows_after_cleaning, rows_for_training, silhouette,
                  cluster_sizes, cluster_means, examples):
    print("Run ID:", run_id)
    print("Source table:", args.source_table)
    print("Rows before cleaning:", rows_before)
    print("Rows after cleaning:", rows_after_cleaning)
    print("Rows for training:", rows_for_training)
    print("KMeans k:", args.k)
    print("Silhouette:", round(silhouette, 4))
    print("Model saved to:", model_path)
    print("Results uploaded to MySQL tables:")
    print("-", f"{args.results_prefix}run_metrics")
    print("-", f"{args.results_prefix}cluster_sizes")
    print("-", f"{args.results_prefix}cluster_means")
    print("-", f"{args.results_prefix}cluster_examples")
    print("Cluster sizes:")
    cluster_sizes.show()
    print("Cluster means:")
    cluster_means.show(truncate=False)
    print("Examples:")
    examples.show(args.k * 5, truncate=False)


def write_single_csv(df, path):
    remove_if_exists(path)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(str(path))


def remove_if_exists(path):
    target = Path(path)
    if target.exists():
        shutil.rmtree(target)


def build_run_id():
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{timestamp}-{uuid.uuid4().hex[:8]}"
