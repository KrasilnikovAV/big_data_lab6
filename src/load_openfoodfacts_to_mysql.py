import argparse

from spark_config import DEFAULT_SPARK_MASTER
from spark_jobs.openfoodfacts_loader import load_openfoodfacts_to_mysql
from sql.mysql import MySQLClient, add_mysql_arguments, env, mysql_config_from_args


def parse_args():
    parser = argparse.ArgumentParser(
        description="Load the prepared OpenFoodFacts dataset into MySQL."
    )
    add_mysql_arguments(parser)
    parser.add_argument("--spark-master", default=env("SPARK_MASTER", DEFAULT_SPARK_MASTER))
    parser.add_argument("--jdbc-jar", default=env("MYSQL_CONNECTOR_JAR", ""))
    parser.add_argument("--input", default=env("OPENFOODFACTS_INPUT", "data/sample_openfoodfacts.csv"))
    parser.add_argument("--sep", default=env("OPENFOODFACTS_SEP", "\t"))
    parser.add_argument("--target-table", default=env("MYSQL_SOURCE_TABLE", "product_nutrition"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    load_openfoodfacts_to_mysql(args, MySQLClient(mysql_config_from_args(args)))
