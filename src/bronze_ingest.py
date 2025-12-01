from pyspark.sql import SparkSession
from pyspark.sql.types import StructField, StructType, StringType, TimestampType, FloatType

from utils import load_paths, read_json, write_delta


def get_spark(app_name: str = "BronzeIngest") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )


# Schemas
order_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("amount", FloatType(), True),
    StructField("status", StringType(), True),
    StructField("order_date", TimestampType(), True),
])

payment_schema = StructType([
    StructField("payment_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("amount_paid", FloatType(), True),
    StructField("payment_method", StringType(), True),
    StructField("payment_date", TimestampType(), True),
])

customer_schema = StructType([
    StructField("customer_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone_number", StringType(), True),
    StructField("segment", StringType(), True),
])


def main():
    spark = get_spark()
    paths = load_paths()

    landing_base = paths["landing_base"].rstrip("/")
    tables_base = paths["tables_base"].rstrip("/")

    order_path = f"{landing_base}/{paths['order_relative_path']}"
    payment_path = f"{landing_base}/{paths['payment_relative_path']}"
    customer_path = f"{landing_base}/{paths['customer_relative_path']}"

    bronze_order_path = f"{tables_base}/{paths['bronze_order_table']}"
    bronze_payment_path = f"{tables_base}/{paths['bronze_payment_table']}"
    bronze_customer_path = f"{tables_base}/{paths['bronze_customer_table']}"

    bronze_order_df = read_json(spark, order_path, order_schema)
    bronze_payment_df = read_json(spark, payment_path, payment_schema)
    bronze_customer_df = read_json(spark, customer_path, customer_schema)

    write_delta(bronze_order_df, bronze_order_path, mode="overwrite")
    write_delta(bronze_payment_df, bronze_payment_path, mode="overwrite")
    write_delta(bronze_customer_df, bronze_customer_path, mode="overwrite")

    spark.stop()


if __name__ == "__main__":
    main()
