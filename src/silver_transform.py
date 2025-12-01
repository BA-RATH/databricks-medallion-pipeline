from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from utils import load_paths, read_delta, write_delta


def get_spark(app_name: str = "SilverTransform") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )


def main():
    spark = get_spark()
    paths = load_paths()

    tables_base = paths["tables_base"].rstrip("/")

    bronze_order_path = f"{tables_base}/{paths['bronze_order_table']}"
    bronze_payment_path = f"{tables_base}/{paths['bronze_payment_table']}"
    bronze_customer_path = f"{tables_base}/{paths['bronze_customer_table']}"

    silver_order_payment_path = f"{tables_base}/{paths['silver_order_payment_table']}"
    silver_customer_order_path = f"{tables_base}/{paths['silver_customer_order_table']}"

    # Read Bronze
    bronze_order_df = read_delta(spark, bronze_order_path)
    bronze_payment_df = read_delta(spark, bronze_payment_path)
    bronze_customer_df = read_delta(spark, bronze_customer_path)


    silver_order_payment = (
        bronze_order_df.alias("o")
        .join(
            bronze_payment_df.alias("p"),
            col("o.order_id") == col("p.order_id"),
            "inner",
        )
        .select(
            col("o.order_id"),
            col("o.customer_id"),
            col("o.amount"),
            col("o.status"),
            col("o.order_date"),
            col("p.payment_id"),
            col("p.amount_paid"),
            col("p.payment_method"),
            col("p.payment_date"),
        )
    )


    silver_customer_order = (
        bronze_customer_df.alias("c")
        .join(
            bronze_order_df.alias("o"),
            col("c.customer_id") == col("o.customer_id"),
            "inner",
        )
        .select(
            col("c.customer_id"),
            col("c.customer_name"),
            col("c.city"),
            col("c.email"),
            col("c.phone_number"),
            col("c.segment"),
            col("o.order_id"),
            col("o.amount"),
            col("o.status"),
            col("o.order_date"),
        )
    )

    write_delta(silver_order_payment, silver_order_payment_path, mode="overwrite")
    write_delta(silver_customer_order, silver_customer_order_path, mode="overwrite")

    spark.stop()


if __name__ == "__main__":
    main()
