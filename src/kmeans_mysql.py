import argparse

from spark_config import DEFAULT_SPARK_MASTER
from spark_jobs.kmeans import run_kmeans
from sql.mysql import MySQLClient, add_mysql_arguments, env, mysql_config_from_args


def parse_args():
    parser = argparse.ArgumentParser(
        description="Train Spark ML KMeans on data loaded from MySQL and write results back to MySQL."
    )
    add_mysql_arguments(parser)
    parser.add_argument("--spark-master", default=env("SPARK_MASTER", DEFAULT_SPARK_MASTER))
    parser.add_argument("--jdbc-jar", default=env("MYSQL_CONNECTOR_JAR", ""))
    parser.add_argument("--source-table", default=env("MYSQL_SOURCE_TABLE", "product_nutrition"))
    parser.add_argument("--results-table", default=env("MYSQL_RESULTS_TABLE", "kmeans_clusters"))
    parser.add_argument("--output-dir", default=env("OUTPUT_DIR", "outputs/mysql_kmeans"))
    parser.add_argument("--k", type=int, default=int(env("KMEANS_K", "5")))
    parser.add_argument("--sample-fraction", type=float, default=float(env("SAMPLE_FRACTION", "1.0")))
    parser.add_argument("--seed", type=int, default=int(env("KMEANS_SEED", "42")))
    parser.add_argument("--run-id", default=env("RUN_ID", ""))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_kmeans(args, MySQLClient(mysql_config_from_args(args)))
