from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as _sum,
    avg,
    count,
    countDistinct,
)

from utils import load_paths, read_delta, write_delta


def get_spark(app_name: str = "GoldAggregate") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )


def main():
    spark = get_spark()
    paths = load_paths()

    tables_base = paths["tables_base"].rstrip("/")

    silver_order_payment_path = f"{tables_base}/{paths['silver_order_payment_table']}"
    silver_customer_order_path = f"{tables_base}/{paths['silver_customer_order_table']}"

    gold_payment_method_path = f"{tables_base}/{paths['gold_payment_method_table']}"
    gold_customer_avg_spend_path = f"{tables_base}/{paths['gold_customer_avg_spend_table']}"
    gold_avg_spend_city_path = f"{tables_base}/{paths['gold_avg_spend_city_table']}"
    gold_segment_count_path = f"{tables_base}/{paths['gold_segment_count_table']}"
    gold_city_daily_revenue_path = f"{tables_base}/{paths['gold_city_daily_revenue_table']}"

    silver_order_payment_df = read_delta(spark, silver_order_payment_path)
    silver_customer_order_df = read_delta(spark, silver_customer_order_path)

    # 1) Payments by payment_method
    gold_payment_method_df = (
        silver_order_payment_df
        .groupBy(col("payment_method"))
        .agg(count("*").alias("total_payment"))
    )

    # 2) Average spend per customer (based on order amount)
    gold_customer_avg_spend_df = (
        silver_order_payment_df
        .groupBy(col("customer_id"))
        .agg(avg("amount").alias("avg_spend"))
    )

    # 3) Average spend per city
    gold_avg_spend_city_df = (
        silver_customer_order_df
        .groupBy(col("city"))
        .agg(avg("amount").alias("avg_spend"))
    )

    # 4) Number of customers per segment
    gold_segment_count_df = (
        silver_customer_order_df
        .groupBy(col("segment"))
        .agg(countDistinct("customer_id").alias("no_of_customers"))
    )

    # 5) City-level daily revenue
    gold_city_daily_revenue_df = (
        silver_customer_order_df
        .groupBy("city", "order_date")
        .agg(_sum("amount").alias("daily_revenue"))
    )

    # Write all Gold tables
    write_delta(gold_payment_method_df, gold_payment_method_path, mode="overwrite")
    write_delta(gold_customer_avg_spend_df, gold_customer_avg_spend_path, mode="overwrite")
    write_delta(gold_avg_spend_city_df, gold_avg_spend_city_path, mode="overwrite")
    write_delta(gold_segment_count_df, gold_segment_count_path, mode="overwrite")
    write_delta(gold_city_daily_revenue_df, gold_city_daily_revenue_path, mode="overwrite")

    spark.stop()


if __name__ == "__main__":
    main()
