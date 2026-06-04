from pyspark.sql.functions import col, regexp_replace, trim

from spark_config import build_spark_session


NUMERIC_COLUMNS = [
    ("energy-kcal_100g", "energy_kcal_100g"),
    ("fat_100g", "fat_100g"),
    ("carbohydrates_100g", "carbohydrates_100g"),
    ("sugars_100g", "sugars_100g"),
    ("proteins_100g", "proteins_100g"),
    ("salt_100g", "salt_100g"),
]


def build_spark(master, jdbc_jar):
    extra_config = {"spark.jars": jdbc_jar} if jdbc_jar else None
    return build_spark_session(
        app_name="OpenFoodFactsMySQLLoader",
        master=master,
        extra_config=extra_config,
    )


def load_openfoodfacts_to_mysql(args, mysql):
    spark = build_spark(args.spark_master, args.jdbc_jar)
    try:
        source_df = (
            spark.read
            .option("header", True)
            .option("sep", args.sep)
            .csv(args.input)
        )
        dataset_df = source_df.select(
            trim(col("code")).alias("product_code"),
            trim(col("product_name")).alias("product_name"),
            trim(col("brands")).alias("brands"),
            *[
                regexp_replace(col(f"`{source_name}`"), ",", ".").cast("double").alias(target_name)
                for source_name, target_name in NUMERIC_COLUMNS
            ],
        )

        mysql.overwrite_table(dataset_df, args.target_table)
        print("Loaded source rows:", source_df.count())
        print("Rows written to MySQL:", dataset_df.count())
        print("Target table:", args.target_table)
    finally:
        spark.stop()
