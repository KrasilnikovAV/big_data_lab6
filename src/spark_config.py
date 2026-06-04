from pyspark.sql import SparkSession


DEFAULT_SPARK_MASTER = "local[2]"
DEFAULT_SPARK_CONFIG = {
    "spark.driver.memory": "1g",
    "spark.driver.cores": "1",
    "spark.executor.memory": "1g",
    "spark.executor.cores": "1",
    "spark.sql.shuffle.partitions": "4",
    "spark.default.parallelism": "2",
}


def build_spark_session(app_name, master=None, extra_config=None):
    builder = SparkSession.builder.appName(app_name).master(
        master or DEFAULT_SPARK_MASTER
    )

    spark_config = DEFAULT_SPARK_CONFIG.copy()
    if extra_config:
        spark_config.update(extra_config)

    for key, value in spark_config.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
