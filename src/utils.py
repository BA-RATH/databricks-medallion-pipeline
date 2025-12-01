import os
import yaml

from pyspark.sql.functions import input_file_name, current_timestamp


def load_paths(config_path: str = "conf/paths.yaml") -> dict:
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def read_json(spark, path: str, schema):
	return (
        spark.read
        .option("multiLine", True)
        .schema(schema)
        .json(path)
        .withColumn("FileName", input_file_name())
        .withColumn("ingestion_ts", current_timestamp())
    )


def write_delta(df, path: str, mode: str = "overwrite"):
       (
        df.write
        .mode(mode)
        .format("delta")
        .save(path)
    )


def read_delta(spark, path: str):
    return spark.read.format("delta").load(path)
