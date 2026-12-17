# Databricks notebook source
# MAGIC %md
# MAGIC ### RetailPulse - E-Commerce Data Pipeline
# MAGIC
# MAGIC This notebook explores and processes the Olist e-commerce dataset using PySpark in Databricks. The data is organized into three layers:
# MAGIC
# MAGIC - **Bronze:** Load the raw CSV files and add ingestion metadata.
# MAGIC - **Silver:** Clean and validate the data.
# MAGIC - **Gold:** Prepare datasets for sales, delivery, product, and customer analysis.
# MAGIC
# MAGIC The Gold datasets are later loaded into Snowflake, where dbt is used for further transformations and Airflow handles orchestration.
# MAGIC
# MAGIC **Tools:** Python, PySpark, Databricks, Delta Lake, Snowflake, dbt, Airflow.

# COMMAND ----------

files = dbutils.fs.ls("/Volumes/retailpulse/raw/raw_files/")

for file in files:
    print(file.name, file.size)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bronze Layer
# MAGIC
# MAGIC In this layer, all 9 raw CSV files are loaded from the Databricks volume and stored as Delta tables in the Bronze schema.
# MAGIC
# MAGIC The original data is preserved, with two additional columns:
# MAGIC - `_source_file`: Identifies the source CSV file.
# MAGIC - `_ingested_at`: Records when the data was ingested.
# MAGIC
# MAGIC This provides a consistent starting point for the cleaning and transformation steps in the Silver layer.

# COMMAND ----------

base_path = "/Volumes/retailpulse/raw/raw_files/"

file_names = [
    "olist_customers_dataset",
    "olist_geolocation_dataset",
    "olist_order_items_dataset",
    "olist_order_payments_dataset",
    "olist_order_reviews_dataset",
    "olist_orders_dataset",
    "olist_products_dataset",
    "olist_sellers_dataset",
    "product_category_name_translation"
]

dfs = {}

for name in file_names:
    dfs[name] = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{base_path}{name}.csv")
    )

print(f"Successfully loaded {len(dfs)} datasets.")


# COMMAND ----------

for name, df in dfs.items():
    print(f"\n{'=' * 60}")
    print(f"DATASET: {name}")
    df.printSchema()

# COMMAND ----------

for name, df in dfs.items():
    print(f"{name}: {df.count():,} rows")

# COMMAND ----------

# DBTITLE 1,Ingest nine Olist datasets into retailpulse.bronze
from pyspark.sql import functions as F
from pyspark.sql.functions import col, current_timestamp
# Idempotent: safe because the schema already exists
spark.sql("CREATE SCHEMA IF NOT EXISTS retailpulse.bronze")

# dfs key (as loaded) -> bronze table name
table_map = {
    "olist_customers_dataset":           "customers",
    "olist_geolocation_dataset":         "geolocation",
    "olist_order_items_dataset":         "order_items",
    "olist_order_payments_dataset":      "order_payments",
    "olist_order_reviews_dataset":       "order_reviews",
    "olist_orders_dataset":              "orders",
    "olist_products_dataset":            "products",
    "olist_sellers_dataset":             "sellers",
    "product_category_name_translation": "product_category_translation",
}

for key, tbl in table_map.items():
    (dfs[key]
        .withColumn("_source_file", col("_metadata.file_path"))# lineage: which CSV each row came from
        .withColumn("_ingested_at", F.current_timestamp())    # when this load ran
        .write
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"retailpulse.bronze.{tbl}"))
    print(f"✓ {key} -> retailpulse.bronze.{tbl}")

# COMMAND ----------

for table in spark.sql("SHOW TABLES IN retailpulse.bronze").collect():
    full_name = f"retailpulse.bronze.{table.tableName}"
    print(f"{table.tableName}: {spark.table(full_name).count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC # 03 – Silver Layer: Data Cleaning & Transformation
# MAGIC
# MAGIC The Silver layer transforms raw Bronze Delta tables into clean, validated, and standardized datasets.
# MAGIC
# MAGIC Key activities:
# MAGIC - Data type corrections
# MAGIC - Null handling
# MAGIC - Duplicate handling
# MAGIC - Data quality validation
# MAGIC - Standardization
# MAGIC - Referential integrity checks
# MAGIC
# MAGIC Source: `retailpulse.bronze`
# MAGIC Target: `retailpulse.silver`

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS retailpulse.silver")

# COMMAND ----------

from pyspark.sql.functions import col, sum
orders_df = spark.table("retailpulse.bronze.orders")
orders_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, count, when

orders_df.select(
    *[
        count(when(col(c).isNull(), 1)).alias(c)
        for c in orders_df.columns
    ]
).show(vertical=True)

# COMMAND ----------

orders_df.groupBy("order_status").count().orderBy("order_status").show()

# COMMAND ----------

from pyspark.sql.functions import col, count, when

orders_df.filter(
    col("order_status") == "delivered"
).select(
    count(when(col("order_approved_at").isNull(), 1)).alias("missing_approval"),
    count(when(col("order_delivered_carrier_date").isNull(), 1)).alias("missing_carrier_date"),
    count(when(col("order_delivered_customer_date").isNull(), 1)).alias("missing_delivery_date")
).show()

# COMMAND ----------

orders_df.filter(
    (col("order_status") == "delivered") &
    (
        col("order_approved_at").isNull() |
        col("order_delivered_carrier_date").isNull() |
        col("order_delivered_customer_date").isNull()
    )
).select(
    "order_id",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date"
).show(30, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col

invalid_timestamps = orders_df.filter(
    (col("order_status") == "delivered") &
    (
        (col("order_approved_at") > col("order_delivered_carrier_date")) |
        (col("order_delivered_carrier_date") > col("order_delivered_customer_date"))
    )
)

print("Invalid timestamp sequences:", invalid_timestamps.count())

# COMMAND ----------

from pyspark.sql.functions import col, count, when

orders_df.filter(
    col("order_status") == "delivered"
).select(
    count(when(
        col("order_approved_at") > col("order_delivered_carrier_date"), 1
    )).alias("approval_after_carrier"),

    count(when(
        col("order_delivered_carrier_date") > col("order_delivered_customer_date"), 1
    )).alias("carrier_after_delivery"),

    count(when(
        col("order_approved_at") > col("order_delivered_customer_date"), 1
    )).alias("approval_after_delivery")
).show()

# COMMAND ----------

orders_df.filter(
    (col("order_status") == "delivered") &
    (col("order_approved_at") > col("order_delivered_carrier_date"))
).select(
    "order_id",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date"
).show(15, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import (
    col, unix_timestamp, avg, min, max, percentile_approx
)

approval_violations = orders_df.filter(
    (col("order_status") == "delivered") &
    (col("order_approved_at") > col("order_delivered_carrier_date"))
).withColumn(
    "difference_hours",
    (
        unix_timestamp("order_approved_at") -
        unix_timestamp("order_delivered_carrier_date")
    ) / 3600
)

approval_violations.select(
    avg("difference_hours").alias("average_hours"),
    min("difference_hours").alias("minimum_hours"),
    max("difference_hours").alias("maximum_hours"),
    percentile_approx("difference_hours", 0.5).alias("median_hours")
).show()

# COMMAND ----------

approval_violations.orderBy(
    col("difference_hours").desc()
).select(
    "order_id",
    "order_approved_at",
    "order_delivered_carrier_date",
    "difference_hours"
).show(10, truncate=False)

# COMMAND ----------

approval_violations.orderBy(
    col("difference_hours").desc()
).select(
    "order_id",
    "order_status",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "difference_hours"
).show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import to_date

approval_violations.groupBy(
    to_date("order_approved_at").alias("approval_date")
).count().orderBy(
    col("count").desc()
).show(15, truncate=False)

# COMMAND ----------

approval_violations.filter(
    to_date("order_approved_at").isin(
        "2018-07-05",
        "2018-04-24"
    )
).select(
    "order_id",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "difference_hours"
).orderBy(
    col("difference_hours").desc()
).show(15, truncate=False)

# COMMAND ----------

approval_violations.filter(
    to_date("order_approved_at").isin(
        "2018-07-05",
        "2018-04-24"
    )
).select(
    "order_id",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date"
).orderBy(
    col("order_approved_at")
).show(15, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, when, lit

silver_orders_df = (
    orders_df
    .withColumn(
        "has_missing_approval",
        col("order_approved_at").isNull()
    )
    .withColumn(
        "has_missing_carrier_date",
        col("order_delivered_carrier_date").isNull()
    )
    .withColumn(
        "has_missing_delivery_date",
        col("order_delivered_customer_date").isNull()
    )
    .withColumn(
        "has_approval_after_carrier",
        col("order_approved_at") > col("order_delivered_carrier_date")
    )
    .withColumn(
        "has_carrier_after_delivery",
        col("order_delivered_carrier_date") > col("order_delivered_customer_date")
    )
    .withColumn(
        "has_approval_after_delivery",
        col("order_approved_at") > col("order_delivered_customer_date")
    )
)


# COMMAND ----------

(
    silver_orders_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retailpulse.silver.orders")
)

print("Silver orders table created successfully.")

# COMMAND ----------

silver_orders = spark.table("retailpulse.silver.orders")

print("Bronze rows:", orders_df.count())
print("Silver rows:", silver_orders.count())


# COMMAND ----------

from pyspark.sql.functions import col, sum, when

quality_summary = silver_orders.select(
    *[
        sum(when(col(c) == True, 1).otherwise(0)).alias(c)
        for c in [
            "has_missing_approval",
            "has_missing_carrier_date",
            "has_missing_delivery_date",
            "has_approval_after_carrier",
            "has_carrier_after_delivery",
            "has_approval_after_delivery"
        ]
    ]
)

quality_summary.show(vertical=True)

# COMMAND ----------

silver_orders.filter(
    col("has_approval_after_carrier")
).groupBy(
    "order_status"
).count().orderBy(
    col("count").desc()
).show()

# COMMAND ----------

silver_orders_df = silver_orders.withColumn(
    "delivered_order_missing_delivery_date",
    (col("order_status") == "delivered") &
    col("order_delivered_customer_date").isNull()
)


# COMMAND ----------

silver_orders_df.filter(
    col("delivered_order_missing_delivery_date")
).count()


# COMMAND ----------

(
    silver_orders_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("retailpulse.silver.orders")
)

print("Silver orders table updated successfully.")

# COMMAND ----------

silver_orders = spark.table("retailpulse.silver.orders")

print("Rows:", silver_orders.count())
print("Columns:", len(silver_orders.columns))

# COMMAND ----------

customers_df = spark.table("retailpulse.bronze.customers")

print("Total rows:", customers_df.count())
print("Distinct customer IDs:", customers_df.select("customer_id").distinct().count())
print("Distinct unique customer IDs:", customers_df.select("customer_unique_id").distinct().count())

customers_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, count, when

customers_df.select(
    *[
        count(when(col(c).isNull(), 1)).alias(c)
        for c in customers_df.columns
    ]
).show(vertical=True)

# COMMAND ----------

customers_df.groupBy("customer_state").count().orderBy("customer_state").show()

customers_df.groupBy("customer_city").count().orderBy(
    col("count").desc()
).show(20, truncate=False)

# COMMAND ----------

print("Distinct states:", customers_df.select("customer_state").distinct().count())

print("Distinct cities:", customers_df.select("customer_city").distinct().count())

customers_df.select("customer_state").distinct().orderBy("customer_state").show(30)

# COMMAND ----------

customers_df.select(
    count(when(col("customer_zip_code_prefix") < 0, 1)).alias("negative_zip"),
    count(when(col("customer_zip_code_prefix") > 99999, 1)).alias("invalid_zip"),
    count(when(col("customer_zip_code_prefix") == 0, 1)).alias("zero_zip")
).show()

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower, upper, lpad

silver_customers_df = (
    customers_df
    .withColumn("customer_id", trim(col("customer_id")))
    .withColumn("customer_unique_id", trim(col("customer_unique_id")))
    .withColumn(
        "customer_zip_code_prefix",
        lpad(col("customer_zip_code_prefix").cast("string"), 5, "0")
    )
    .withColumn("customer_city", lower(trim(col("customer_city"))))
    .withColumn("customer_state", upper(trim(col("customer_state"))))
)

silver_customers_df.printSchema()

# COMMAND ----------

(
    silver_customers_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retailpulse.silver.customers")
)

# COMMAND ----------

silver_customers = spark.table("retailpulse.silver.customers")

print("Bronze rows:", customers_df.count())
print("Silver rows:", silver_customers.count())

silver_customers.show(5, truncate=False)

# COMMAND ----------

order_items_df = spark.table("retailpulse.bronze.order_items")

print("Total rows:", order_items_df.count())

order_items_df.printSchema()

order_items_df.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, count, when

# Check missing values
order_items_df.select([
    count(when(col(c).isNull(), 1)).alias(c)
    for c in order_items_df.columns
]).show(vertical=True)

# Check duplicate order-item combinations
duplicate_items = (
    order_items_df
    .groupBy("order_id", "order_item_id")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate order-item combinations:", duplicate_items.count())

# COMMAND ----------

from pyspark.sql.functions import col, count, when

order_items_df.select(
    count(when(col("price") <= 0, 1)).alias("non_positive_price"),
    count(when(col("freight_value") < 0, 1)).alias("negative_freight"),
    count(when(col("freight_value") == 0, 1)).alias("zero_freight")
).show()

# COMMAND ----------

from pyspark.sql.functions import col, trim

silver_order_items_df = (
    order_items_df
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("product_id", trim(col("product_id")))
    .withColumn("seller_id", trim(col("seller_id")))
    .withColumn("price", col("price").cast("decimal(10,2)"))
    .withColumn("freight_value", col("freight_value").cast("decimal(10,2)"))
)

silver_order_items_df.printSchema()

# COMMAND ----------

(
    silver_order_items_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retailpulse.silver.order_items")
)

# COMMAND ----------

silver_order_items = spark.table("retailpulse.silver.order_items")

print("Bronze rows:", order_items_df.count())
print("Silver rows:", silver_order_items.count())

print("Silver schema:")
silver_order_items.printSchema()

# COMMAND ----------

payments_df = spark.table("retailpulse.bronze.order_payments")

print("Rows:", payments_df.count())
payments_df.printSchema()
payments_df.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, count, when

# Null check
payments_df.select([
    count(when(col(c).isNull(), 1)).alias(c)
    for c in payments_df.columns
]).show(vertical=True)

# Composite key duplicate check
duplicate_payments = (
    payments_df
    .groupBy("order_id", "payment_sequential")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate payment records:", duplicate_payments.count())

# COMMAND ----------

payments_df.select(
    count(when(col("payment_value") <= 0, 1)).alias("non_positive_payment"),
    count(when(col("payment_value") < 0, 1)).alias("negative_payment"),
    count(when(col("payment_installments") <= 0, 1)).alias("invalid_installments"),
    count(when(col("payment_sequential") <= 0, 1)).alias("invalid_sequence")
).show()

payments_df.groupBy("payment_type").count().orderBy("count", ascending=False).show()

# COMMAND ----------

from pyspark.sql.functions import col

print("Non-positive payment records:")
payments_df.filter(
    col("payment_value") <= 0
).show(truncate=False)

print("Invalid installment records:")
payments_df.filter(
    col("payment_installments") <= 0
).show(truncate=False)

print("Undefined payment types:")
payments_df.filter(
    col("payment_type") == "not_defined"
).show(truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower, when

silver_payments_df = (
    payments_df
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("payment_type", lower(trim(col("payment_type"))))
    .withColumn(
        "payment_value",
        col("payment_value").cast("decimal(10,2)")
    )
    .withColumn(
        "has_non_positive_payment",
        col("payment_value") <= 0
    )
    .withColumn(
        "has_invalid_installments",
        col("payment_installments") <= 0
    )
    .withColumn(
        "has_undefined_payment_type",
        col("payment_type") == "not_defined"
    )
)

silver_payments_df.printSchema()

# COMMAND ----------

(
    silver_payments_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retailpulse.silver.payments")
)

# COMMAND ----------

silver_payments = spark.table("retailpulse.silver.payments")

print("Bronze rows:", payments_df.count())
print("Silver rows:", silver_payments.count())

silver_payments.groupBy(
    "has_non_positive_payment",
    "has_invalid_installments",
    "has_undefined_payment_type"
).count().show()

silver_payments.printSchema()

# COMMAND ----------


from pyspark.sql.functions import col, count, when

tables = {
    "geolocation": {
        "key": ["geolocation_zip_code_prefix",
                "geolocation_lat",
                "geolocation_lng",
                "geolocation_city",
                "geolocation_state"]
    },
    "order_reviews": {
        "key": ["review_id"]
    },
    "products": {
        "key": ["product_id"]
    },
    "sellers": {
        "key": ["seller_id"]
    },
    "product_category_translation": {
        "key": ["product_category_name"]
    }
}

for table_name, config in tables.items():
    print(f"\n{'='*70}")
    print(f"TABLE: {table_name.upper()}")
    print(f"{'='*70}")

    df = spark.table(f"retailpulse.bronze.{table_name}")

    print("Rows:", df.count())
    print("\nSchema:")
    df.printSchema()

    print("\nNull counts:")
    df.select([
        count(when(col(c).isNull(), 1)).alias(c)
        for c in df.columns
    ]).show(vertical=True)

    key_columns = config["key"]

    duplicates = (
        df.groupBy(*key_columns)
          .count()
          .filter(col("count") > 1)
    )

    print(f"Duplicate key combinations: {duplicates.count()}")

    print("\nSample records:")
    df.show(5, truncate=False)


# COMMAND ----------

from pyspark.sql.functions import col, count, when

products_df = spark.table("retailpulse.bronze.products")

print("Bronze rows:", products_df.count())

products_df.select(
    count(when(col("product_id").isNull(), 1)).alias("missing_product_id"),
    count(when(col("product_category_name").isNull(), 1)).alias("missing_category"),
    count(when(col("product_weight_g").isNull(), 1)).alias("missing_weight"),
    count(when(col("product_length_cm").isNull(), 1)).alias("missing_length"),
    count(when(col("product_height_cm").isNull(), 1)).alias("missing_height"),
    count(when(col("product_width_cm").isNull(), 1)).alias("missing_width")
).show()

products_df.select(
    count(when(col("product_weight_g") <= 0, 1)).alias("invalid_weight"),
    count(when(col("product_length_cm") <= 0, 1)).alias("invalid_length"),
    count(when(col("product_height_cm") <= 0, 1)).alias("invalid_height"),
    count(when(col("product_width_cm") <= 0, 1)).alias("invalid_width"),
    count(when(col("product_photos_qty") < 0, 1)).alias("negative_photos")
).show()

# COMMAND ----------

products_df.filter(
    col("product_weight_g").isNull() |
    (col("product_weight_g") <= 0) |
    col("product_length_cm").isNull() |
    col("product_height_cm").isNull() |
    col("product_width_cm").isNull()
).select(
    "product_id",
    "product_category_name",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm"
).show(20, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower, coalesce, lit

silver_products_df = (
    products_df
    .withColumn("product_id", trim(col("product_id")))
    .withColumn(
        "product_category_name",
        lower(trim(col("product_category_name")))
    )
    .withColumn(
        "has_missing_category",
        col("product_category_name").isNull()
    )
    .withColumn(
        "has_missing_weight",
        col("product_weight_g").isNull()
    )
    .withColumn(
        "has_non_positive_weight",
        coalesce(col("product_weight_g") <= 0, lit(False))
    )
    .withColumn(
        "has_missing_dimensions",
        col("product_length_cm").isNull() |
        col("product_height_cm").isNull() |
        col("product_width_cm").isNull()
    )
    .withColumn(
        "has_missing_product_attributes",
        col("product_name_lenght").isNull() |
        col("product_description_lenght").isNull() |
        col("product_photos_qty").isNull()
    )
)

silver_products_df.printSchema()

# COMMAND ----------

(
    silver_products_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retailpulse.silver.products")
)

# COMMAND ----------

silver_products = spark.table("retailpulse.silver.products")

print("Bronze rows:", products_df.count())
print("Silver rows:", silver_products.count())

silver_products.groupBy(
    "has_missing_category",
    "has_missing_weight",
    "has_non_positive_weight",
    "has_missing_dimensions",
    "has_missing_product_attributes"
).count().show()

# COMMAND ----------

sellers_df = spark.table("retailpulse.bronze.sellers")

print("Total rows:", sellers_df.count())
sellers_df.printSchema()
sellers_df.show(5, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower, upper, lpad

silver_sellers_df = (
    sellers_df
    .withColumn("seller_id", trim(col("seller_id")))
    .withColumn(
        "seller_zip_code_prefix",
        lpad(col("seller_zip_code_prefix").cast("string"), 5, "0")
    )
    .withColumn("seller_city", lower(trim(col("seller_city"))))
    .withColumn("seller_state", upper(trim(col("seller_state"))))
)

silver_sellers_df.printSchema()
silver_sellers_df.show(5, truncate=False)

# COMMAND ----------

(
    silver_sellers_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retailpulse.silver.sellers")
)

# COMMAND ----------

from pyspark.sql.functions import col, length

silver_sellers = spark.table("retailpulse.silver.sellers")

print("Bronze rows:", sellers_df.count())
print("Silver rows:", silver_sellers.count())

print("Duplicate seller IDs:",
      silver_sellers.groupBy("seller_id")
      .count()
      .filter(col("count") > 1)
      .count())

print("Null values:")
silver_sellers.select([
    col(c).isNull().cast("int").alias(c)
    for c in silver_sellers.columns
]).groupBy().sum().show()

print("Invalid ZIP lengths:",
      silver_sellers.filter(
          length(col("seller_zip_code_prefix")) != 5
      ).count())

# COMMAND ----------

category_translation_df = spark.table(
    "retailpulse.bronze.product_category_translation"
)

print("Total rows:", category_translation_df.count())
category_translation_df.printSchema()
category_translation_df.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower

silver_category_translation_df = (
    category_translation_df
    .withColumn(
        "product_category_name",
        lower(trim(col("product_category_name")))
    )
    .withColumn(
        "product_category_name_english",
        lower(trim(col("product_category_name_english")))
    )
)

silver_category_translation_df.printSchema()
silver_category_translation_df.show(10, truncate=False)

# COMMAND ----------

(
    silver_category_translation_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retailpulse.silver.product_category_translation")
)

# COMMAND ----------

from pyspark.sql.functions import col

silver_categories = spark.table(
    "retailpulse.silver.product_category_translation"
)

print("Bronze rows:", category_translation_df.count())
print("Silver rows:", silver_categories.count())

print(
    "Duplicate Portuguese categories:",
    silver_categories
    .groupBy("product_category_name")
    .count()
    .filter(col("count") > 1)
    .count()
)

print(
    "Duplicate English categories:",
    silver_categories
    .groupBy("product_category_name_english")
    .count()
    .filter(col("count") > 1)
    .count()
)

silver_categories.select(
    col("product_category_name").isNull().cast("int").alias("null_portuguese"),
    col("product_category_name_english").isNull().cast("int").alias("null_english")
).groupBy().sum().show()

# COMMAND ----------

geolocation_df = spark.table("retailpulse.bronze.geolocation")

print("Total rows:", geolocation_df.count())
geolocation_df.printSchema()
geolocation_df.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col

geo_columns = [
    "geolocation_zip_code_prefix",
    "geolocation_lat",
    "geolocation_lng",
    "geolocation_city",
    "geolocation_state"
]

# Check missing values
geolocation_df.select([
    col(c).isNull().cast("int").alias(c)
    for c in geo_columns
]).groupBy().sum().show()

# Count exact duplicate location records
total_rows = geolocation_df.count()

distinct_locations = (
    geolocation_df
    .select(*geo_columns)
    .dropDuplicates()
    .count()
)

print("Total rows:", total_rows)
print("Distinct location records:", distinct_locations)
print("Exact duplicate rows:", total_rows - distinct_locations)

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower, upper, lpad

silver_geolocation_df = (
    geolocation_df
    .select(*geo_columns)
    .dropDuplicates()
    .withColumn(
        "geolocation_zip_code_prefix",
        lpad(
            col("geolocation_zip_code_prefix").cast("string"),
            5,
            "0"
        )
    )
    .withColumn(
        "geolocation_city",
        lower(trim(col("geolocation_city")))
    )
    .withColumn(
        "geolocation_state",
        upper(trim(col("geolocation_state")))
    )
)

print("Deduplicated rows:", silver_geolocation_df.count())
silver_geolocation_df.printSchema()

# COMMAND ----------

silver_geolocation_df = (
    geolocation_df
    .dropDuplicates(geo_columns)
    .withColumn(
        "geolocation_zip_code_prefix",
        lpad(
            col("geolocation_zip_code_prefix").cast("string"),
            5,
            "0"
        )
    )
    .withColumn(
        "geolocation_city",
        lower(trim(col("geolocation_city")))
    )
    .withColumn(
        "geolocation_state",
        upper(trim(col("geolocation_state")))
    )
)

print("Silver rows:", silver_geolocation_df.count())
silver_geolocation_df.printSchema()

# COMMAND ----------

(
    silver_geolocation_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("retailpulse.silver.geolocation")
)

# COMMAND ----------

from pyspark.sql.functions import col, length

silver_geolocation = spark.table("retailpulse.silver.geolocation")

print("Bronze rows:", geolocation_df.count())
print("Silver rows:", silver_geolocation.count())

print(
    "Duplicate location groups:",
    silver_geolocation
    .groupBy(*geo_columns)
    .count()
    .filter(col("count") > 1)
    .count()
)

print(
    "Invalid ZIP lengths:",
    silver_geolocation
    .filter(length(col("geolocation_zip_code_prefix")) != 5)
    .count()
)

silver_geolocation.select([
    col(c).isNull().cast("int").alias(c)
    for c in silver_geolocation.columns
]).groupBy().sum().show()

# COMMAND ----------

reviews_df = spark.table("retailpulse.bronze.order_reviews")

print("Total rows:", reviews_df.count())

reviews_df.printSchema()

reviews_df.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, sum, when, expr

# 1. Missing values
reviews_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in reviews_df.columns
]).show(truncate=False)

# 2. Check review scores safely
reviews_df.select(
    "review_score"
).distinct().orderBy("review_score").show(30, truncate=False)

# 3. Check malformed review scores
reviews_df.select(
    expr("try_cast(review_score AS INT)").alias("score")
).filter(
    col("score").isNull()
).count()

# 4. Check duplicate review IDs
print(
    "Duplicate review ID groups:",
    reviews_df
    .groupBy("review_id")
    .count()
    .filter(
        (col("review_id").isNotNull()) & (col("count") > 1)
    )
    .count()
)

# COMMAND ----------

from pyspark.sql.functions import expr, col

invalid_scores_df = reviews_df.filter(
    col("review_score").isNotNull() &
    expr("try_cast(review_score AS INT)").isNull()
)

print("Invalid non-null scores:", invalid_scores_df.count())

invalid_scores_df.select(
    "review_id",
    "order_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date"
).show(20, truncate=False)

# COMMAND ----------

reviews_df.filter(
    expr("try_cast(review_score AS INT) < 1 OR try_cast(review_score AS INT) > 5")
).select(
    "review_id", "order_id", "review_score"
).show(20, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, expr

# 1. Review IDs that don't match the expected 32-character hexadecimal format
print(
    "Malformed review IDs:",
    reviews_df.filter(
        ~col("review_id").rlike("^[0-9a-fA-F]{32}$")
    ).count()
)

# 2. Order IDs that don't match the expected format
print(
    "Malformed order IDs:",
    reviews_df.filter(
        ~col("order_id").rlike("^[0-9a-fA-F]{32}$")
    ).count()
)

# 3. Scores that are not integers from 1 to 5
print(
    "Invalid score values:",
    reviews_df.filter(
        ~expr("try_cast(review_score AS INT) BETWEEN 1 AND 5")
    ).count()
)

# COMMAND ----------

from pyspark.sql.functions import col

malformed_reviews = reviews_df.filter(
    ~col("review_id").rlike("^[0-9a-fA-F]{32}$") |
    ~col("order_id").rlike("^[0-9a-fA-F]{32}$")
)

print("Malformed records:", malformed_reviews.count())

malformed_reviews.select(
    "review_id",
    "order_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp"
).show(30, truncate=False)

# COMMAND ----------

reviews_test_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("multiLine", True)
    .csv("/Volumes/retailpulse/raw/raw_files/olist_order_reviews_dataset.csv")
)

print("Rows:", reviews_test_df.count())

reviews_test_df.printSchema()

reviews_test_df.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, expr

def profile_reviews(df, name):
    print(f"\n--- {name} ---")
    print("Total rows:", df.count())

    print(
        "Malformed review IDs:",
        df.filter(
            ~col("review_id").rlike("^[0-9a-fA-F]{32}$")
        ).count()
    )

    print(
        "Malformed order IDs:",
        df.filter(
            ~col("order_id").rlike("^[0-9a-fA-F]{32}$")
        ).count()
    )

    print(
        "Invalid non-null scores:",
        df.filter(
            col("review_score").isNotNull() &
            expr("try_cast(review_score AS INT) IS NULL")
        ).count()
    )

    print(
        "Duplicate review ID groups:",
        df.groupBy("review_id")
        .count()
        .filter(
            col("review_id").isNotNull() & (col("count") > 1)
        )
        .count()
    )


profile_reviews(reviews_df, "Original Bronze")
profile_reviews(reviews_test_df, "Multiline Test")

# COMMAND ----------

malformed_test_df = reviews_test_df.filter(
    ~col("review_id").rlike("^[0-9a-fA-F]{32}$") |
    ~col("order_id").rlike("^[0-9a-fA-F]{32}$")
)

malformed_test_df.show(40, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, count

duplicate_review_ids = (
    reviews_test_df
    .groupBy("review_id")
    .agg(count("*").alias("record_count"))
    .filter(
        col("review_id").isNotNull() &
        (col("record_count") > 1)
    )
)

print("Duplicate ID groups:", duplicate_review_ids.count())

duplicate_review_ids.orderBy(
    col("record_count").desc()
).show(20, truncate=False)

# COMMAND ----------

reviews_test_df.filter(
    col("review_id") == "08528f70f579f0c830189efc523d2182"
).show(truncate=False)

# COMMAND ----------

from pyspark.sql.functions import count, countDistinct

duplicate_analysis = (
    reviews_test_df
    .groupBy("review_id")
    .agg(
        count("*").alias("record_count"),
        countDistinct("order_id").alias("distinct_orders")
    )
    .filter(
        col("review_id").isNotNull() &
        (col("record_count") > 1)
    )
)

duplicate_analysis.groupBy(
    "record_count",
    "distinct_orders"
).count().orderBy(
    "record_count",
    "distinct_orders"
).show(50, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import countDistinct

duplicate_content_check = (
    reviews_test_df
    .groupBy("review_id")
    .agg(
        count("*").alias("record_count"),
        countDistinct("review_score").alias("score_versions"),
        countDistinct("review_comment_title").alias("title_versions"),
        countDistinct("review_comment_message").alias("message_versions"),
        countDistinct("review_creation_date").alias("creation_date_versions"),
        countDistinct("review_answer_timestamp").alias("answer_date_versions")
    )
    .filter(col("record_count") > 1)
)

duplicate_content_check.show(30, truncate=False)

# COMMAND ----------

duplicate_review_pairs = (
    reviews_test_df
    .groupBy("review_id", "order_id")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate review-order pairs:", duplicate_review_pairs.count())

duplicate_review_pairs.show(20, truncate=False)

# COMMAND ----------

reviews_test_df.filter(
    ~col("review_id").rlike("^[a-fA-F0-9]{32}$") |
    ~col("order_id").rlike("^[a-fA-F0-9]{32}$")
).show(50, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import (
    col, sum, when, expr
)

reviews_test_df.select(
    sum(when(
        col("review_id").isNull(), 1
    ).otherwise(0)).alias("missing_review_id"),

    sum(when(
        col("order_id").isNull(), 1
    ).otherwise(0)).alias("missing_order_id"),

    sum(when(
        col("review_score").isNull(), 1
    ).otherwise(0)).alias("missing_score"),

    sum(when(
        col("review_score").isNotNull() &
        expr("try_cast(review_score AS INT)").isNull(), 1
    ).otherwise(0)).alias("invalid_score"),

    sum(when(
        ~col("review_id").rlike("^[a-fA-F0-9]{32}$"), 1
    ).otherwise(0)).alias("malformed_review_id"),

    sum(when(
        ~col("order_id").rlike("^[a-fA-F0-9]{32}$"), 1
    ).otherwise(0)).alias("malformed_order_id")
).show(truncate=False)

# COMMAND ----------

from pyspark.sql.functions import expr, col, sum, when

reviews_test_df.select(
    sum(
        when(
            expr("try_cast(review_score AS INT)") < 1, 1
        ).otherwise(0)
    ).alias("scores_below_1"),

    sum(
        when(
            expr("try_cast(review_score AS INT)") > 5, 1
        ).otherwise(0)
    ).alias("scores_above_5"),

    sum(
        when(
            expr("try_cast(review_score AS INT)").between(1, 5), 1
        ).otherwise(0)
    ).alias("valid_scores")
).show()

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

reviews_bronze_df = (
    reviews_test_df
    .withColumn(
        "_source_file",
        lit("olist_order_reviews_dataset.csv")
    )
    .withColumn(
        "_ingested_at",
        current_timestamp()
    )
)

reviews_bronze_df.printSchema()

# COMMAND ----------

(
    reviews_bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("retailpulse.bronze.order_reviews")
)

# COMMAND ----------

spark.table("retailpulse.bronze.order_reviews").count()

# COMMAND ----------

reviews_df = spark.table("retailpulse.bronze.order_reviews")

reviews_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, trim

reviews_clean_df = (
    reviews_df
    .withColumn("review_id", trim(col("review_id")))
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("review_comment_title", trim(col("review_comment_title")))
    .withColumn("review_comment_message", trim(col("review_comment_message")))
)

# COMMAND ----------

from pyspark.sql.functions import expr, when

reviews_clean_df = (
    reviews_clean_df
    .withColumn(
        "review_score",
        expr("try_cast(review_score AS INT)")
    )
    .withColumn(
        "has_invalid_score",
        when(
            col("review_score").isNull() |
            (~col("review_score").between(1, 5)),
            True
        ).otherwise(False)
    )
)

# COMMAND ----------

from pyspark.sql.functions import to_timestamp

reviews_clean_df = (
    reviews_clean_df
    .withColumn(
        "review_creation_date",
        to_timestamp(col("review_creation_date"), "yyyy-MM-dd HH:mm:ss")
    )
    .withColumn(
        "review_answer_timestamp",
        to_timestamp(col("review_answer_timestamp"), "yyyy-MM-dd HH:mm:ss")
    )
)

# COMMAND ----------

from pyspark.sql.functions import (
    col, trim, to_timestamp, when, expr
)

reviews_clean_df = (
    reviews_df
    # Preserve original timestamp strings temporarily
    .withColumn("_creation_date_raw", col("review_creation_date"))
    .withColumn("_answer_timestamp_raw", col("review_answer_timestamp"))

    # Standardize IDs and comments
    .withColumn("review_id", trim(col("review_id")))
    .withColumn("order_id", trim(col("order_id")))
    .withColumn("review_comment_title", trim(col("review_comment_title")))
    .withColumn("review_comment_message", trim(col("review_comment_message")))

    # Safely convert review score
    .withColumn(
        "review_score",
        expr("try_cast(review_score AS INT)")
    )
    .withColumn(
        "has_invalid_score",
        col("review_score").isNull() |
        (~col("review_score").between(1, 5))
    )

    # Parse timestamps
    .withColumn(
        "review_creation_date",
        expr("try_to_timestamp(_creation_date_raw, 'yyyy-MM-dd HH:mm:ss')")
    )
    .withColumn(
        "review_answer_timestamp",
        expr("try_to_timestamp(_answer_timestamp_raw, 'yyyy-MM-dd HH:mm:ss')")
    )

    # Missing timestamp flags
    .withColumn(
        "has_missing_creation_date",
        col("_creation_date_raw").isNull() |
        (trim(col("_creation_date_raw")) == "")
    )
    .withColumn(
        "has_missing_answer_timestamp",
        col("_answer_timestamp_raw").isNull() |
        (trim(col("_answer_timestamp_raw")) == "")
    )

    # Invalid timestamp flags
    .withColumn(
        "has_invalid_creation_date",
        (~col("has_missing_creation_date")) &
        col("review_creation_date").isNull()
    )
    .withColumn(
        "has_invalid_answer_timestamp",
        (~col("has_missing_answer_timestamp")) &
        col("review_answer_timestamp").isNull()
    )

    # Remove temporary columns
    .drop("_creation_date_raw", "_answer_timestamp_raw")
)

# COMMAND ----------

from pyspark.sql.functions import col, when

reviews_clean_df = (
    reviews_clean_df
    .withColumn(
        "has_missing_review_id",
        col("review_id").isNull() | (col("review_id") == "")
    )
    .withColumn(
        "has_malformed_review_id",
        col("review_id").isNotNull() &
        (~col("review_id").rlike("^[a-fA-F0-9]{32}$"))
    )
    .withColumn(
        "has_missing_order_id",
        col("order_id").isNull() | (col("order_id") == "")
    )
    .withColumn(
        "has_malformed_order_id",
        col("order_id").isNotNull() &
        (~col("order_id").rlike("^[a-fA-F0-9]{32}$"))
    )
)

# COMMAND ----------

duplicate_review_pairs = (
    reviews_clean_df
    .groupBy("review_id", "order_id")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate review-order pairs:", duplicate_review_pairs.count())

# COMMAND ----------

(
    reviews_clean_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("retailpulse.silver.order_reviews")
)

# COMMAND ----------

silver_reviews_df = spark.table("retailpulse.silver.order_reviews")

print("Bronze rows:", reviews_df.count())
print("Silver rows:", silver_reviews_df.count())

silver_reviews_df.groupBy(
    "has_invalid_score",
    "has_missing_creation_date",
    "has_missing_answer_timestamp",
    "has_malformed_review_id",
    "has_malformed_order_id"
).count().show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # 3. Gold Layer
# MAGIC
# MAGIC ## Objective
# MAGIC Transform cleaned Silver datasets into business-ready analytical tables for reporting and business insights.
# MAGIC
# MAGIC ## Planned Gold Tables
# MAGIC 1. **Gold Sales:** Revenue, orders, products, and category performance.
# MAGIC 2. **Gold Delivery:** Delivery performance and delays.
# MAGIC 3. **Gold Products:** Product and category analysis.
# MAGIC 4. **Gold Customers:** Customer purchasing behaviour.
# MAGIC
# MAGIC ## Approach
# MAGIC - Combine relevant Silver tables.
# MAGIC - Apply business-level transformations.
# MAGIC - Prevent duplicate records and revenue inflation.
# MAGIC - Validate results before saving as Delta tables.

# COMMAND ----------

orders_df = spark.table("retailpulse.silver.orders")
order_items_df = spark.table("retailpulse.silver.order_items")
products_df = spark.table("retailpulse.silver.products")
category_translation_df = spark.table(
    "retailpulse.silver.product_category_translation"
)

print("Orders:", orders_df.count())
print("Order Items:", order_items_df.count())
print("Products:", products_df.count())
print("Category Translations:", category_translation_df.count())

# COMMAND ----------

print("Orders unique IDs:", orders_df.select("order_id").distinct().count())

print(
    "Order item order IDs:",
    order_items_df.select("order_id").distinct().count()
)

print("Products unique IDs:", products_df.select("product_id").distinct().count())

print(
    "Category translation unique keys:",
    category_translation_df.select("product_category_name").distinct().count()
)

# COMMAND ----------

orders_without_items_df = (
    orders_df
    .join(
        order_items_df.select("order_id").distinct(),
        on="order_id",
        how="left_anti"
    )
)

print("Orders without items:", orders_without_items_df.count())

orders_without_items_df.groupBy("order_status").count().show()

# COMMAND ----------

print(
    "Order items without products:",
    order_items_df.join(
        products_df.select("product_id"),
        on="product_id",
        how="left_anti"
    ).count()
)

print(
    "Products without category translation:",
    products_df.filter(col("product_category_name").isNotNull())
    .join(
        category_translation_df.select("product_category_name"),
        on="product_category_name",
        how="left_anti"
    ).count()
)

# COMMAND ----------

from pyspark.sql.functions import col

o = orders_df.alias("o")
oi = order_items_df.alias("oi")
p = products_df.alias("p")
ct = category_translation_df.alias("ct")

gold_sales_df = (
    oi
    .join(
        o,
        col("oi.order_id") == col("o.order_id"),
        "inner"
    )
    .join(
        p,
        col("oi.product_id") == col("p.product_id"),
        "left"
    )
    .join(
        ct,
        col("p.product_category_name") ==
        col("ct.product_category_name"),
        "left"
    )
    .select(
        col("oi.order_id"),
        col("oi.order_item_id"),
        col("o.customer_id"),
        col("o.order_status"),
        col("o.order_purchase_timestamp"),
        col("o.order_approved_at"),
        col("o.order_delivered_carrier_date"),
        col("o.order_delivered_customer_date"),
        col("o.order_estimated_delivery_date"),
        col("oi.product_id"),
        col("oi.seller_id"),
        col("oi.shipping_limit_date"),
        col("oi.price"),
        col("oi.freight_value"),
        col("p.product_category_name"),
        col("ct.product_category_name_english")
    )
)

# COMMAND ----------

print("Order Items:", order_items_df.count())
print("Gold Sales:", gold_sales_df.count())

gold_sales_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import (
    col, to_date, year, month
)

gold_sales_df = (
    gold_sales_df
    .withColumn(
        "purchase_date",
        to_date(col("order_purchase_timestamp"))
    )
    .withColumn(
        "purchase_year",
        year(col("order_purchase_timestamp"))
    )
    .withColumn(
        "purchase_month",
        month(col("order_purchase_timestamp"))
    )
    .withColumn(
        "item_revenue",
        col("price")
    )
    .withColumn(
        "item_total_amount",
        col("price") + col("freight_value")
    )
)

# COMMAND ----------

from pyspark.sql.functions import (
    count, sum, countDistinct, min, max
)

gold_sales_df.select(
    count("*").alias("total_items"),
    countDistinct("order_id").alias("total_orders"),
    countDistinct("product_id").alias("unique_products"),
    sum("item_revenue").alias("total_product_revenue"),
    sum("freight_value").alias("total_freight"),
    sum("item_total_amount").alias("total_amount")
).show(truncate=False)

# COMMAND ----------

spark.sql("""
CREATE SCHEMA IF NOT EXISTS retailpulse.gold
""")

# COMMAND ----------

(
    gold_sales_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("retailpulse.gold.gold_sales")
)

# COMMAND ----------

print(
    "Gold Sales rows:",
    spark.table("retailpulse.gold.gold_sales").count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.2 Gold Delivery
# MAGIC
# MAGIC ### Objective
# MAGIC Analyze order fulfillment and delivery performance.
# MAGIC
# MAGIC ### Key Metrics
# MAGIC - Average delivery time
# MAGIC - Estimated vs actual delivery
# MAGIC - Late delivery rate
# MAGIC - On-time delivery rate
# MAGIC - Delivery performance by customer state
# MAGIC
# MAGIC ### Source Tables
# MAGIC - Silver Orders
# MAGIC - Silver Customers
# MAGIC
# MAGIC ### Target Table
# MAGIC `retailpulse.gold.gold_delivery`

# COMMAND ----------

orders_df = spark.table("retailpulse.silver.orders")
customers_df = spark.table("retailpulse.silver.customers")

print("Orders:", orders_df.count())
print("Customers:", customers_df.count())

# COMMAND ----------

print(
    "Duplicate customer IDs:",
    customers_df.groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

print(
    "Orders without customers:",
    orders_df.join(
        customers_df.select("customer_id"),
        on="customer_id",
        how="left_anti"
    ).count()
)

# COMMAND ----------

from pyspark.sql.functions import (
    col, datediff, when
)

o = orders_df.alias("o")
c = customers_df.alias("c")

gold_delivery_df = (
    o.join(
        c,
        col("o.customer_id") == col("c.customer_id"),
        "left"
    )
    .select(
        col("o.order_id"),
        col("o.customer_id"),
        col("o.order_status"),
        col("o.order_purchase_timestamp"),
        col("o.order_approved_at"),
        col("o.order_delivered_carrier_date"),
        col("o.order_delivered_customer_date"),
        col("o.order_estimated_delivery_date"),
        col("c.customer_city"),
        col("c.customer_state"),
        col("c.customer_zip_code_prefix")
    )
    .withColumn(
        "actual_delivery_days",
        datediff(
            col("order_delivered_customer_date"),
            col("order_purchase_timestamp")
        )
    )
    .withColumn(
        "estimated_delivery_days",
        datediff(
            col("order_estimated_delivery_date"),
            col("order_purchase_timestamp")
        )
    )
    .withColumn(
        "delivery_delay_days",
        datediff(
            col("order_delivered_customer_date"),
            col("order_estimated_delivery_date")
        )
    )
    .withColumn(
        "is_late_delivery",
        when(
            col("order_delivered_customer_date").isNotNull() &
            col("order_estimated_delivery_date").isNotNull(),
            col("delivery_delay_days") > 0
        )
    )
)

# COMMAND ----------

from pyspark.sql.functions import (
    count, countDistinct, sum, avg, min, max
)

gold_delivery_df.select(
    count("*").alias("total_orders"),
    countDistinct("order_id").alias("unique_orders"),
    sum(
        when(col("order_delivered_customer_date").isNotNull(), 1)
        .otherwise(0)
    ).alias("delivered_orders"),
    sum(
        when(col("is_late_delivery") == True, 1)
        .otherwise(0)
    ).alias("late_deliveries"),
    avg("actual_delivery_days").alias("avg_delivery_days"),
    avg("delivery_delay_days").alias("avg_delivery_delay_days")
).show(truncate=False)

# COMMAND ----------

gold_delivery_df.groupBy("order_status") \
    .count() \
    .orderBy("order_status") \
    .show()

# COMMAND ----------

from pyspark.sql.functions import when, col

gold_delivery_df = (
    gold_delivery_df
    .withColumn(
        "has_missing_actual_delivery",
        col("order_delivered_customer_date").isNull()
    )
    .withColumn(
        "has_missing_estimated_delivery",
        col("order_estimated_delivery_date").isNull()
    )
    .withColumn(
        "has_delivery_timestamp_issue",
        (col("order_status") == "delivered") &
        col("order_delivered_customer_date").isNull()
    )
)

# COMMAND ----------

(
    gold_delivery_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("retailpulse.gold.gold_delivery")
)

# COMMAND ----------

print(
    "Gold Delivery rows:",
    spark.table("retailpulse.gold.gold_delivery").count()
)

# COMMAND ----------

products_df = spark.table("retailpulse.silver.products")
gold_sales_df = spark.table("retailpulse.gold.gold_sales")

# COMMAND ----------

products_df.printSchema()
gold_sales_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.3 Gold Products
# MAGIC
# MAGIC ### Objective
# MAGIC Create a product-level analytical dataset containing all products, including products with no sales, enriched with sales performance metrics and English category names.
# MAGIC
# MAGIC ### Key Metrics
# MAGIC - Items sold
# MAGIC - Number of orders containing each product
# MAGIC - Total product revenue
# MAGIC - Average selling price
# MAGIC - Total freight collected
# MAGIC
# MAGIC ### Source Tables
# MAGIC - Silver Products
# MAGIC - Gold Sales
# MAGIC - Silver Product Category Translation
# MAGIC
# MAGIC ### Target Table
# MAGIC `retailpulse.gold.gold_products`
# MAGIC
# MAGIC ### Data Grain
# MAGIC One row per product (`product_id`).
# MAGIC
# MAGIC ### Transformation Approach
# MAGIC 1. Use Silver Products as the base to retain the complete product catalogue.
# MAGIC 2. Aggregate Gold Sales by product ID.
# MAGIC 3. Join the aggregated sales metrics using a left join.
# MAGIC 4. Add English product category names through category translation.
# MAGIC 5. Replace missing sales metrics with zero.
# MAGIC 6. Validate product uniqueness and row counts before saving.

# COMMAND ----------

print("Silver Products:", products_df.count())
print("Gold Sales:", gold_sales_df.count())

# COMMAND ----------

from pyspark.sql.functions import (
    count,
    countDistinct,
    sum,
    avg
)

product_sales_df = (
    gold_sales_df
    .groupBy("product_id")
    .agg(
        count("*").alias("items_sold"),
        countDistinct("order_id").alias("total_orders"),
        sum("item_revenue").alias("total_product_revenue"),
        avg("price").alias("average_selling_price"),
        sum("freight_value").alias("total_freight")
    )
)

# COMMAND ----------

print("Product sales rows:", product_sales_df.count())
product_sales_df.show(5, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, coalesce, lit

category_translation_df = (
    spark.table("retailpulse.silver.product_category_translation")
    .select(
        "product_category_name",
        "product_category_name_english"
    )
)

gold_products_df = (
    products_df
    .join(product_sales_df, on="product_id", how="left")
    .join(
        category_translation_df,
        on="product_category_name",
        how="left"
    )
    .withColumn("items_sold", coalesce(col("items_sold"), lit(0)))
    .withColumn("total_orders", coalesce(col("total_orders"), lit(0)))
    .withColumn(
        "total_product_revenue",
        coalesce(col("total_product_revenue"), lit(0))
    )
    .withColumn(
        "average_selling_price",
        coalesce(col("average_selling_price"), lit(0))
    )
    .withColumn("total_freight", coalesce(col("total_freight"), lit(0)))
)

# COMMAND ----------

print("Gold Products rows:", gold_products_df.count())

print(
    "Unique products:",
    gold_products_df.select("product_id").distinct().count()
)

gold_products_df.select(
    "product_id",
    "product_category_name",
    "product_category_name_english",
    "items_sold",
    "total_orders",
    "total_product_revenue",
    "average_selling_price",
    "total_freight"
).show(10, truncate=False)

# COMMAND ----------

(
    gold_products_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("retailpulse.gold.gold_products")
)

# COMMAND ----------

print(
    "Gold Products rows:",
    spark.table("retailpulse.gold.gold_products").count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.4 Gold Customers
# MAGIC
# MAGIC ### Objective
# MAGIC Create a customer-level analytical dataset to understand customer purchasing behavior, spending patterns, and satisfaction.
# MAGIC
# MAGIC ### Key Metrics
# MAGIC - Total orders per customer
# MAGIC - Total items purchased
# MAGIC - Total product spending
# MAGIC - Total freight paid
# MAGIC - Average order value
# MAGIC - Average review score
# MAGIC
# MAGIC ### Source Tables
# MAGIC - Silver Customers
# MAGIC - Gold Sales
# MAGIC - Silver Order Reviews
# MAGIC
# MAGIC ### Target Table
# MAGIC `retailpulse.gold.gold_customers`
# MAGIC
# MAGIC ### Data Grain
# MAGIC One row per actual customer (customer_unique_id).
# MAGIC
# MAGIC ### Transformation Approach
# MAGIC 1. Use Silver Customers as the base dataset to retain all customer records.
# MAGIC 2. Aggregate Gold Sales by customer to calculate purchasing metrics.
# MAGIC 3. Aggregate order reviews separately to calculate customer satisfaction.
# MAGIC 4. Join the aggregated datasets to the customer base.
# MAGIC 5. Replace missing numerical metrics with zero where appropriate.
# MAGIC 6. Validate uniqueness and row counts before saving.

# COMMAND ----------

customers_df = spark.table("retailpulse.silver.customers")
gold_sales_df = spark.table("retailpulse.gold.gold_sales")
reviews_df = spark.table("retailpulse.silver.order_reviews")

# COMMAND ----------

print("Customers:", customers_df.count())
print("Gold Sales:", gold_sales_df.count())
print("Reviews:", reviews_df.count())

customers_df.printSchema()
reviews_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, countDistinct, sum, avg,
    coalesce, lit
)

customer_order_sales_df = (
    gold_sales_df
    .groupBy("customer_id", "order_id")
    .agg(
        count("*").alias("items_in_order"),
        sum("item_revenue").alias("order_revenue"),
        sum("freight_value").alias("order_freight")
    )
)

# COMMAND ----------

customer_sales_df = (
    customer_order_sales_df
    .groupBy("customer_id")
    .agg(
        countDistinct("order_id").alias("total_orders"),
        sum("items_in_order").alias("total_items_purchased"),
        sum("order_revenue").alias("total_product_spending"),
        sum("order_freight").alias("total_freight_paid"),
        avg("order_revenue").alias("average_order_value")
    )
)

# COMMAND ----------

print("Customer sales rows:", customer_sales_df.count())

customer_sales_df.show(5, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import countDistinct

review_order_check = (
    reviews_df
    .groupBy("order_id")
    .agg(countDistinct("review_id").alias("review_count"))
)

review_order_check.orderBy(
    col("review_count").desc()
).show(10)

# COMMAND ----------

from pyspark.sql.functions import avg, count, countDistinct

order_review_scores_df = (
    reviews_df
    .filter(
        col("order_id").isNotNull() &
        col("review_score").between(1, 5)
    )
    .groupBy("order_id")
    .agg(
        avg("review_score").alias("order_average_review_score"),
        count("*").alias("valid_review_count")
    )
)

# COMMAND ----------

orders_df = spark.table("retailpulse.silver.orders")

customer_reviews_df = (
    order_review_scores_df
    .join(
        orders_df.select("order_id", "customer_id"),
        on="order_id",
        how="inner"
    )
    .groupBy("customer_id")
    .agg(
        avg("order_average_review_score").alias("average_review_score"),
        countDistinct("order_id").alias("orders_reviewed"),
        sum("valid_review_count").alias("total_valid_reviews")
    )
)

# COMMAND ----------

print("Customer review rows:", customer_reviews_df.count())
customer_reviews_df.show(5, truncate=False)

# COMMAND ----------

gold_customers_df = (
    customers_df
    .join(customer_sales_df, on="customer_id", how="left")
    .join(customer_reviews_df, on="customer_id", how="left")
    .withColumn("total_orders", coalesce(col("total_orders"), lit(0)))
    .withColumn(
        "total_items_purchased",
        coalesce(col("total_items_purchased"), lit(0))
    )
    .withColumn(
        "total_product_spending",
        coalesce(col("total_product_spending"), lit(0))
    )
    .withColumn(
        "total_freight_paid",
        coalesce(col("total_freight_paid"), lit(0))
    )
    .withColumn(
        "average_order_value",
        coalesce(col("average_order_value"), lit(0))
    )
    .withColumn(
        "orders_reviewed",
        coalesce(col("orders_reviewed"), lit(0))
    )
    .withColumn(
        "total_valid_reviews",
        coalesce(col("total_valid_reviews"), lit(0))
    )
)

# COMMAND ----------

print("Gold Customers rows:", gold_customers_df.count())

print(
    "Unique customers:",
    gold_customers_df.select("customer_id").distinct().count()
)

gold_customers_df.show(10, truncate=False)


# COMMAND ----------

customer_mapping_df = customers_df.select(
    "customer_id",
    "customer_unique_id"
)

# COMMAND ----------

customer_sales_unique_df = (
    customer_order_sales_df
    .join(customer_mapping_df, on="customer_id", how="inner")
    .groupBy("customer_unique_id")
    .agg(
        countDistinct("order_id").alias("total_orders"),
        sum("items_in_order").alias("total_items_purchased"),
        sum("order_revenue").alias("total_product_spending"),
        sum("order_freight").alias("total_freight_paid"),
        avg("order_revenue").alias("average_order_value")
    )
)

# COMMAND ----------

customer_reviews_unique_df = (
    order_review_scores_df
    .join(
        orders_df.select("order_id", "customer_id"),
        on="order_id",
        how="inner"
    )
    .join(customer_mapping_df, on="customer_id", how="inner")
    .groupBy("customer_unique_id")
    .agg(
        avg("order_average_review_score").alias("average_review_score"),
        countDistinct("order_id").alias("orders_reviewed"),
        sum("valid_review_count").alias("total_valid_reviews")
    )
)

# COMMAND ----------

print("Unique customer sales:", customer_sales_unique_df.count())
print("Unique customer reviews:", customer_reviews_unique_df.count())

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

customer_location_window = (
    Window
    .partitionBy("customer_unique_id")
    .orderBy(
        col("order_purchase_timestamp").desc_nulls_last(),
        col("customer_id").desc()
    )
)

customer_base_df = (
    customers_df
    .join(
        orders_df.select("customer_id", "order_purchase_timestamp"),
        on="customer_id",
        how="left"
    )
    .withColumn(
        "location_rank",
        row_number().over(customer_location_window)
    )
    .filter(col("location_rank") == 1)
    .select(
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )
)

# COMMAND ----------

gold_customers_df = (
    customer_base_df
    .join(
        customer_sales_unique_df,
        on="customer_unique_id",
        how="left"
    )
    .join(
        customer_reviews_unique_df,
        on="customer_unique_id",
        how="left"
    )
    .withColumn(
        "total_orders",
        coalesce(col("total_orders"), lit(0))
    )
    .withColumn(
        "total_items_purchased",
        coalesce(col("total_items_purchased"), lit(0))
    )
    .withColumn(
        "total_product_spending",
        coalesce(col("total_product_spending"), lit(0))
    )
    .withColumn(
        "total_freight_paid",
        coalesce(col("total_freight_paid"), lit(0))
    )
    .withColumn(
        "orders_reviewed",
        coalesce(col("orders_reviewed"), lit(0))
    )
    .withColumn(
        "total_valid_reviews",
        coalesce(col("total_valid_reviews"), lit(0))
    )
)

# COMMAND ----------

print("Gold Customers rows:", gold_customers_df.count())

print(
    "Unique customers:",
    gold_customers_df.select("customer_unique_id").distinct().count()
)

gold_customers_df.show(10, truncate=False)

# COMMAND ----------

gold_customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("retailpulse.gold.gold_customers")

# COMMAND ----------

saved_customers_df = spark.table(
    "retailpulse.gold.gold_customers"
)

print("Saved rows:", saved_customers_df.count())

print(
    "Unique customers:",
    saved_customers_df.select("customer_unique_id").distinct().count()
)

# COMMAND ----------

print("Spark version:", spark.version)

print(
    "Databricks runtime:",
    spark.conf.get("spark.databricks.clusterUsageTags.sparkVersion", "Not available")
)

# COMMAND ----------

gold_sales_df = spark.table(
    "retailpulse.gold.gold_sales"
)

gold_sales_df.coalesce(1).write \
    .mode("overwrite") \
    .parquet(
        "/Volumes/retailpulse/raw/raw_files/snowflake_exports/gold_sales"
    )

# COMMAND ----------

display(
    dbutils.fs.ls(
        "/Volumes/retailpulse/raw/raw_files/snowflake_exports/gold_sales"
    )
)

# COMMAND ----------

dbutils.secrets.listScopes()

# COMMAND ----------

import requests

snowflake_url = "https://app.snowflake.com/nfctjpx/jz57781"

try:
    response = requests.get(snowflake_url, timeout=15)
    print("HTTP Status:", response.status_code)
    print("Snowflake endpoint is reachable.")
except Exception as e:
    print("Connection failed:")
    print(type(e).__name__, str(e))

# COMMAND ----------

import importlib.util

connector = importlib.util.find_spec("snowflake.connector")

if connector:
    print("Snowflake Python Connector is installed.")
else:
    print("Snowflake Python Connector is NOT installed.")

# COMMAND ----------

import snowflake.connector

print("Connector version:", snowflake.connector.__version__)
print("Import successful!")

# COMMAND ----------

import snowflake.connector
from getpass import getpass

account = "NFCTJPX-JZ57781"
user = "UMERTAHIR7"
password = getpass("Enter Snowflake password: ")

conn = snowflake.connector.connect(
    account=account,
    user=user,
    password=password,
    warehouse="RETAILPULSE_WH",
    database="RETAILPULSE_DB",
    schema="GOLD",
    role="ACCOUNTADMIN"
)

print("Snowflake connection established!")

# COMMAND ----------

cursor = conn.cursor()

cursor.execute("""
SELECT
    CURRENT_ACCOUNT(),
    CURRENT_ROLE(),
    CURRENT_WAREHOUSE(),
    CURRENT_DATABASE(),
    CURRENT_SCHEMA(),
    CURRENT_VERSION()
""")

print(cursor.fetchone())

# COMMAND ----------

gold_sales_df = spark.table("retailpulse.gold.gold_sales")

print("Total rows:", gold_sales_df.count())
print("\nGold Sales Schema:")
gold_sales_df.printSchema()

print("\nSample records:")
display(gold_sales_df.limit(5))

# COMMAND ----------

create_table_sql = """
CREATE TABLE IF NOT EXISTS RETAILPULSE_DB.GOLD.GOLD_SALES (
    ORDER_ID VARCHAR,
    ORDER_ITEM_ID NUMBER(10,0),
    CUSTOMER_ID VARCHAR,
    ORDER_STATUS VARCHAR,
    ORDER_PURCHASE_TIMESTAMP TIMESTAMP_NTZ,
    ORDER_APPROVED_AT TIMESTAMP_NTZ,
    ORDER_DELIVERED_CARRIER_DATE TIMESTAMP_NTZ,
    ORDER_DELIVERED_CUSTOMER_DATE TIMESTAMP_NTZ,
    ORDER_ESTIMATED_DELIVERY_DATE TIMESTAMP_NTZ,
    PRODUCT_ID VARCHAR,
    SELLER_ID VARCHAR,
    SHIPPING_LIMIT_DATE TIMESTAMP_NTZ,
    PRICE NUMBER(10,2),
    FREIGHT_VALUE NUMBER(10,2),
    PRODUCT_CATEGORY_NAME VARCHAR,
    PRODUCT_CATEGORY_NAME_ENGLISH VARCHAR,
    PURCHASE_DATE DATE,
    PURCHASE_YEAR NUMBER(10,0),
    PURCHASE_MONTH NUMBER(10,0),
    ITEM_REVENUE NUMBER(10,2),
    ITEM_TOTAL_AMOUNT NUMBER(11,2)
)
"""

cursor = conn.cursor()
cursor.execute(create_table_sql)

print("GOLD_SALES table created successfully!")

# COMMAND ----------

cursor.execute("""
DESC TABLE RETAILPULSE_DB.GOLD.GOLD_SALES
""")

for row in cursor.fetchall():
    print(row[0], "|", row[1], "|", row[2])

# COMMAND ----------

cursor.execute("""
    SELECT COUNT(*)
    FROM RETAILPULSE_DB.GOLD.GOLD_SALES
""")

existing_rows = cursor.fetchone()[0]

print("Existing Snowflake rows:", existing_rows)

if existing_rows == 0:
    print("Ready for initial data load.")
else:
    print("Table is not empty. Do not insert yet.")

# COMMAND ----------

from itertools import islice

columns = [
    "order_id",
    "order_item_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "product_id",
    "seller_id",
    "shipping_limit_date",
    "price",
    "freight_value",
    "product_category_name",
    "product_category_name_english",
    "purchase_date",
    "purchase_year",
    "purchase_month",
    "item_revenue",
    "item_total_amount"
]

batch_size = 1000

placeholders = ", ".join(["%s"] * len(columns))

insert_sql = f"""
INSERT INTO RETAILPULSE_DB.GOLD.GOLD_SALES
({", ".join(columns)})
VALUES ({placeholders})
"""

cursor = conn.cursor()
conn.autocommit(False)

total_inserted = 0

try:
    rows_iterator = gold_sales_df.select(*columns).toLocalIterator()

    while True:
        batch_rows = list(islice(rows_iterator, batch_size))

        if not batch_rows:
            break

        batch_data = [
            tuple(row[column] for column in columns)
            for row in batch_rows
        ]

        cursor.executemany(insert_sql, batch_data)

        total_inserted += len(batch_data)

        print(f"Inserted: {total_inserted:,} / 112,650")

    conn.commit()

    print("\nTransfer completed successfully!")
    print("Total rows transferred:", total_inserted)

except Exception as e:
    conn.rollback()
    print("Transfer failed. Transaction rolled back.")
    raise e

# COMMAND ----------

from pyspark.sql import functions as F

# Databricks source metrics
source_metrics = gold_sales_df.agg(
    F.count("*").alias("rows"),
    F.countDistinct("order_id").alias("orders"),
    F.sum("item_revenue").alias("revenue"),
    F.sum("freight_value").alias("freight"),
    F.sum("item_total_amount").alias("total_amount")
).first()

# Snowflake destination metrics
cursor.execute("""
SELECT
    COUNT(*),
    COUNT(DISTINCT ORDER_ID),
    SUM(ITEM_REVENUE),
    SUM(FREIGHT_VALUE),
    SUM(ITEM_TOTAL_AMOUNT)
FROM RETAILPULSE_DB.GOLD.GOLD_SALES
""")

target_metrics = cursor.fetchone()

print("DATBRICKS SOURCE:", source_metrics)
print("SNOWFLAKE TARGET:", target_metrics)

print("\nRow count match:", source_metrics["rows"] == target_metrics[0])
print("Order count match:", source_metrics["orders"] == target_metrics[1])
print("Revenue match:", source_metrics["revenue"] == target_metrics[2])
print("Freight match:", source_metrics["freight"] == target_metrics[3])
print("Total amount match:", source_metrics["total_amount"] == target_metrics[4])

# COMMAND ----------

gold_delivery_df = spark.table(
    "retailpulse.gold.gold_delivery"
)

print("Rows:", gold_delivery_df.count())
gold_delivery_df.printSchema()

# COMMAND ----------

create_delivery_sql = """
CREATE TABLE IF NOT EXISTS RETAILPULSE_DB.GOLD.GOLD_DELIVERY (
    ORDER_ID VARCHAR,
    CUSTOMER_ID VARCHAR,
    ORDER_STATUS VARCHAR,
    ORDER_PURCHASE_TIMESTAMP TIMESTAMP_NTZ,
    ORDER_APPROVED_AT TIMESTAMP_NTZ,
    ORDER_DELIVERED_CARRIER_DATE TIMESTAMP_NTZ,
    ORDER_DELIVERED_CUSTOMER_DATE TIMESTAMP_NTZ,
    ORDER_ESTIMATED_DELIVERY_DATE TIMESTAMP_NTZ,
    CUSTOMER_CITY VARCHAR,
    CUSTOMER_STATE VARCHAR,
    CUSTOMER_ZIP_CODE_PREFIX VARCHAR,
    ACTUAL_DELIVERY_DAYS NUMBER(10,0),
    ESTIMATED_DELIVERY_DAYS NUMBER(10,0),
    DELIVERY_DELAY_DAYS NUMBER(10,0),
    IS_LATE_DELIVERY BOOLEAN,
    HAS_MISSING_ACTUAL_DELIVERY BOOLEAN,
    HAS_MISSING_ESTIMATED_DELIVERY BOOLEAN,
    HAS_DELIVERY_TIMESTAMP_ISSUE BOOLEAN
)
"""

cursor.execute(create_delivery_sql)

print("GOLD_DELIVERY table created!")

# COMMAND ----------

cursor.execute("""
DESC TABLE RETAILPULSE_DB.GOLD.GOLD_DELIVERY
""")

for row in cursor.fetchall():
    print(row[0], "|", row[1])

# COMMAND ----------

cursor.execute("""
SELECT COUNT(*)
FROM RETAILPULSE_DB.GOLD.GOLD_DELIVERY
""")

existing_rows = cursor.fetchone()[0]

print("Existing rows:", existing_rows)

if existing_rows == 0:
    print("Ready for initial load.")
else:
    print("Table is not empty. Stop before inserting.")

# COMMAND ----------

from itertools import islice

columns = [
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "customer_city",
    "customer_state",
    "customer_zip_code_prefix",
    "actual_delivery_days",
    "estimated_delivery_days",
    "delivery_delay_days",
    "is_late_delivery",
    "has_missing_actual_delivery",
    "has_missing_estimated_delivery",
    "has_delivery_timestamp_issue"
]

insert_sql = f"""
INSERT INTO RETAILPULSE_DB.GOLD.GOLD_DELIVERY
({", ".join(columns)})
VALUES ({", ".join(["%s"] * len(columns))})
"""

cursor = conn.cursor()
conn.autocommit(False)

total_inserted = 0
batch_size = 1000

try:
    rows_iterator = gold_delivery_df.select(*columns).toLocalIterator()

    while True:
        batch_rows = list(islice(rows_iterator, batch_size))

        if not batch_rows:
            break

        batch_data = [
            tuple(row[column] for column in columns)
            for row in batch_rows
        ]

        cursor.executemany(insert_sql, batch_data)
        total_inserted += len(batch_data)

        print(f"Inserted: {total_inserted:,} / 99,441")

    conn.commit()

    print("\nGold Delivery transfer completed!")
    print("Total rows transferred:", total_inserted)

except Exception:
    conn.rollback()
    print("Transfer failed. Transaction rolled back.")
    raise

# COMMAND ----------

from pyspark.sql import functions as F

# Databricks source metrics
source = gold_delivery_df.agg(
    F.count("*").alias("rows"),
    F.countDistinct("order_id").alias("orders"),
    F.sum(F.col("is_late_delivery").cast("int")).alias("late_deliveries"),
    F.sum(F.col("has_missing_actual_delivery").cast("int")).alias("missing_actual"),
    F.sum(F.col("has_missing_estimated_delivery").cast("int")).alias("missing_estimated"),
    F.sum(F.col("has_delivery_timestamp_issue").cast("int")).alias("timestamp_issues"),
    F.round(F.avg("actual_delivery_days"), 2).alias("avg_delivery_days"),
    F.round(F.avg("delivery_delay_days"), 2).alias("avg_delay_days")
).first()

# Snowflake destination metrics
cursor.execute("""
SELECT
    COUNT(*),
    COUNT(DISTINCT ORDER_ID),
    COUNT_IF(IS_LATE_DELIVERY = TRUE),
    COUNT_IF(HAS_MISSING_ACTUAL_DELIVERY = TRUE),
    COUNT_IF(HAS_MISSING_ESTIMATED_DELIVERY = TRUE),
    COUNT_IF(HAS_DELIVERY_TIMESTAMP_ISSUE = TRUE),
    ROUND(AVG(ACTUAL_DELIVERY_DAYS), 2),
    ROUND(AVG(DELIVERY_DELAY_DAYS), 2)
FROM RETAILPULSE_DB.GOLD.GOLD_DELIVERY
""")

target = cursor.fetchone()

print("DATABRICKS SOURCE:", source)
print("SNOWFLAKE TARGET:", target)

labels = [
    "Rows",
    "Distinct orders",
    "Late deliveries",
    "Missing actual delivery",
    "Missing estimated delivery",
    "Timestamp issues",
    "Average delivery days",
    "Average delay days"
]

print("\nVALIDATION RESULTS")

for i, label in enumerate(labels):
    match = source[i] == target[i]
    print(f"{label}: {'MATCH' if match else 'MISMATCH'}")

# COMMAND ----------

from decimal import Decimal

print("VALIDATION RESULTS")

for i, label in enumerate(labels):
    source_value = source[i]
    target_value = target[i]

    if source_value is None and target_value is None:
        match = True
    elif isinstance(source_value, float):
        match = abs(source_value - float(target_value)) < 0.0001
    else:
        match = source_value == target_value

    print(f"{label}: {'MATCH' if match else 'MISMATCH'}")

# COMMAND ----------

gold_products_df = spark.table(
    "retailpulse.gold.gold_products"
)

print("Rows:", gold_products_df.count())
gold_products_df.printSchema()

# COMMAND ----------

create_products_sql = """
CREATE TABLE IF NOT EXISTS RETAILPULSE_DB.GOLD.GOLD_PRODUCTS (
    PRODUCT_CATEGORY_NAME VARCHAR,
    PRODUCT_ID VARCHAR,
    PRODUCT_NAME_LENGHT NUMBER(10,0),
    PRODUCT_DESCRIPTION_LENGHT NUMBER(10,0),
    PRODUCT_PHOTOS_QTY NUMBER(10,0),
    PRODUCT_WEIGHT_G NUMBER(10,0),
    PRODUCT_LENGTH_CM NUMBER(10,0),
    PRODUCT_HEIGHT_CM NUMBER(10,0),
    PRODUCT_WIDTH_CM NUMBER(10,0),
    _SOURCE_FILE VARCHAR,
    _INGESTED_AT TIMESTAMP_NTZ,
    HAS_MISSING_CATEGORY BOOLEAN,
    HAS_MISSING_WEIGHT BOOLEAN,
    HAS_NON_POSITIVE_WEIGHT BOOLEAN,
    HAS_MISSING_DIMENSIONS BOOLEAN,
    HAS_MISSING_PRODUCT_ATTRIBUTES BOOLEAN,
    ITEMS_SOLD NUMBER(19,0),
    TOTAL_ORDERS NUMBER(19,0),
    TOTAL_PRODUCT_REVENUE NUMBER(20,2),
    AVERAGE_SELLING_PRICE NUMBER(16,6),
    TOTAL_FREIGHT NUMBER(20,2),
    PRODUCT_CATEGORY_NAME_ENGLISH VARCHAR
)
"""

cursor.execute(create_products_sql)

print("GOLD_PRODUCTS table created successfully!")

# COMMAND ----------

cursor.execute("""
DESC TABLE RETAILPULSE_DB.GOLD.GOLD_PRODUCTS
""")

for row in cursor.fetchall():
    print(row[0], "|", row[1])

# COMMAND ----------

cursor.execute("""
SELECT COUNT(*)
FROM RETAILPULSE_DB.GOLD.GOLD_PRODUCTS
""")

existing_rows = cursor.fetchone()[0]

print("Existing rows:", existing_rows)

if existing_rows == 0:
    print("Ready for initial load.")
else:
    print("Table is not empty. Stop before inserting.")

# COMMAND ----------

from itertools import islice

columns = [
    "product_category_name",
    "product_id",
    "product_name_lenght",
    "product_description_lenght",
    "product_photos_qty",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm",
    "_source_file",
    "_ingested_at",
    "has_missing_category",
    "has_missing_weight",
    "has_non_positive_weight",
    "has_missing_dimensions",
    "has_missing_product_attributes",
    "items_sold",
    "total_orders",
    "total_product_revenue",
    "average_selling_price",
    "total_freight",
    "product_category_name_english"
]

insert_sql = f"""
INSERT INTO RETAILPULSE_DB.GOLD.GOLD_PRODUCTS
({", ".join(columns)})
VALUES ({", ".join(["%s"] * len(columns))})
"""

cursor = conn.cursor()
conn.autocommit(False)

total_inserted = 0
batch_size = 1000

try:
    rows_iterator = gold_products_df.select(*columns).toLocalIterator()

    while True:
        batch_rows = list(islice(rows_iterator, batch_size))

        if not batch_rows:
            break

        batch_data = [
            tuple(row[column] for column in columns)
            for row in batch_rows
        ]

        cursor.executemany(insert_sql, batch_data)
        total_inserted += len(batch_data)

        print(f"Inserted: {total_inserted:,} / 32,951")

    conn.commit()

    print("\nGold Products transfer completed!")
    print("Total rows transferred:", total_inserted)

except Exception:
    conn.rollback()
    print("Transfer failed. Transaction rolled back.")
    raise

# COMMAND ----------

from pyspark.sql import functions as F

# Databricks source metrics
source = gold_products_df.agg(
    F.count("*").alias("rows"),
    F.countDistinct("product_id").alias("products"),
    F.sum("items_sold").alias("items_sold"),
    F.sum("total_orders").alias("total_orders"),
    F.sum("total_product_revenue").alias("revenue"),
    F.avg("average_selling_price").alias("avg_selling_price"),
    F.sum("total_freight").alias("freight"),
    F.sum(F.col("has_missing_category").cast("int")).alias("missing_category"),
    F.sum(F.col("has_missing_weight").cast("int")).alias("missing_weight"),
    F.sum(F.col("has_non_positive_weight").cast("int")).alias("invalid_weight"),
    F.sum(F.col("has_missing_dimensions").cast("int")).alias("missing_dimensions"),
    F.sum(F.col("has_missing_product_attributes").cast("int")).alias("missing_attributes")
).first()

# Snowflake destination metrics
cursor.execute("""
SELECT
    COUNT(*),
    COUNT(DISTINCT PRODUCT_ID),
    SUM(ITEMS_SOLD),
    SUM(TOTAL_ORDERS),
    SUM(TOTAL_PRODUCT_REVENUE),
    AVG(AVERAGE_SELLING_PRICE),
    SUM(TOTAL_FREIGHT),
    COUNT_IF(HAS_MISSING_CATEGORY = TRUE),
    COUNT_IF(HAS_MISSING_WEIGHT = TRUE),
    COUNT_IF(HAS_NON_POSITIVE_WEIGHT = TRUE),
    COUNT_IF(HAS_MISSING_DIMENSIONS = TRUE),
    COUNT_IF(HAS_MISSING_PRODUCT_ATTRIBUTES = TRUE)
FROM RETAILPULSE_DB.GOLD.GOLD_PRODUCTS
""")

target = cursor.fetchone()

labels = [
    "Rows",
    "Distinct products",
    "Items sold",
    "Total orders",
    "Product revenue",
    "Average selling price",
    "Total freight",
    "Missing category",
    "Missing weight",
    "Non-positive weight",
    "Missing dimensions",
    "Missing product attributes"
]

print("DATABRICKS SOURCE:", source)
print("SNOWFLAKE TARGET:", target)
print("\nVALIDATION RESULTS")

for i, label in enumerate(labels):
    source_value = source[i]
    target_value = target[i]

    if source_value is None and target_value is None:
        match = True
    elif isinstance(source_value, float):
        match = abs(source_value - float(target_value)) < 0.000001
    else:
        match = source_value == target_value

    print(f"{label}: {'MATCH' if match else 'MISMATCH'}")

# COMMAND ----------

from decimal import Decimal

for i, label in enumerate(labels):
    source_value = source[i]
    target_value = target[i]

    if source_value is None and target_value is None:
        match = True

    elif isinstance(source_value, (float, Decimal)):
        match = abs(
            Decimal(str(source_value)) -
            Decimal(str(target_value))
        ) < Decimal("0.000001")

    else:
        match = source_value == target_value

    print(f"{label}: {'MATCH' if match else 'MISMATCH'}")

# COMMAND ----------

gold_customers_df = spark.table("retailpulse.gold.gold_customers")

print("Rows:", gold_customers_df.count())
gold_customers_df.printSchema()

# COMMAND ----------

# MAGIC %sql
# MAGIC USE ROLE ACCOUNTADMIN;
# MAGIC USE WAREHOUSE RETAILPULSE_WH;
# MAGIC USE DATABASE RETAILPULSE_DB;
# MAGIC USE SCHEMA GOLD;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS GOLD_CUSTOMERS (
# MAGIC     CUSTOMER_UNIQUE_ID          VARCHAR,
# MAGIC     CUSTOMER_ZIP_CODE_PREFIX    VARCHAR,
# MAGIC     CUSTOMER_CITY               VARCHAR,
# MAGIC     CUSTOMER_STATE              VARCHAR,
# MAGIC     TOTAL_ORDERS                NUMBER(19,0),
# MAGIC     TOTAL_ITEMS_PURCHASED       NUMBER(19,0),
# MAGIC     TOTAL_PRODUCT_SPENDING      NUMBER(30,2),
# MAGIC     TOTAL_FREIGHT_PAID          NUMBER(30,2),
# MAGIC     AVERAGE_ORDER_VALUE         NUMBER(24,6),
# MAGIC     AVERAGE_REVIEW_SCORE        FLOAT,
# MAGIC     ORDERS_REVIEWED             NUMBER(19,0),
# MAGIC     TOTAL_VALID_REVIEWS         NUMBER(19,0)
# MAGIC );

# COMMAND ----------

from itertools import islice

columns = [
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state",
    "total_orders",
    "total_items_purchased",
    "total_product_spending",
    "total_freight_paid",
    "average_order_value",
    "average_review_score",
    "orders_reviewed",
    "total_valid_reviews"
]

insert_sql = """
INSERT INTO RETAILPULSE_DB.GOLD.GOLD_CUSTOMERS
(
    CUSTOMER_UNIQUE_ID,
    CUSTOMER_ZIP_CODE_PREFIX,
    CUSTOMER_CITY,
    CUSTOMER_STATE,
    TOTAL_ORDERS,
    TOTAL_ITEMS_PURCHASED,
    TOTAL_PRODUCT_SPENDING,
    TOTAL_FREIGHT_PAID,
    AVERAGE_ORDER_VALUE,
    AVERAGE_REVIEW_SCORE,
    ORDERS_REVIEWED,
    TOTAL_VALID_REVIEWS
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

cursor = conn.cursor()
conn.autocommit(False)

total_inserted = 0
batch_size = 1000

try:
    rows_iterator = gold_customers_df.select(*columns).toLocalIterator()

    while True:
        batch_rows = list(islice(rows_iterator, batch_size))

        if not batch_rows:
            break

        batch_data = [
            tuple(row[column] for column in columns)
            for row in batch_rows
        ]

        cursor.executemany(insert_sql, batch_data)
        total_inserted += len(batch_data)

        print(f"Inserted: {total_inserted}")

    conn.commit()
    print("Transfer completed successfully!")

except Exception:
    conn.rollback()
    raise

# COMMAND ----------

from pyspark.sql.functions import (
    count, countDistinct, sum, avg
)
source = gold_customers_df.agg(
    count("*").alias("rows"),
    countDistinct("customer_unique_id").alias("distinct_customers"),
    sum("total_orders").alias("total_orders"),
    sum("total_items_purchased").alias("total_items"),
    sum("total_product_spending").alias("total_spending"),
    sum("total_freight_paid").alias("total_freight"),
    avg("average_order_value").alias("avg_order_value"),
    avg("average_review_score").alias("avg_review_score"),
    sum("orders_reviewed").alias("orders_reviewed"),
    sum("total_valid_reviews").alias("total_reviews")
).first()

print(source)

# COMMAND ----------

gold_customers_df = spark.table("retailpulse.gold.gold_customers")

print("Rows:", gold_customers_df.count())

# COMMAND ----------

# DBTITLE 1,Monthly sales trend (report chart data)
from pyspark.sql.functions import col, date_format, sum as _sum, countDistinct

gold_sales_df = spark.table("retailpulse.gold.gold_sales")

monthly_sales_df = (
    gold_sales_df
    .withColumn(
        "purchase_month",
        date_format("order_purchase_timestamp", "yyyy-MM")
    )
    .groupBy("purchase_month")
    .agg(
        _sum("price").alias("product_revenue"),
        countDistinct("order_id").alias("orders")
    )
    .orderBy("purchase_month")
)

display(monthly_sales_df)

# COMMAND ----------

# DBTITLE 1,Order status distribution (report chart data)
from pyspark.sql.functions import col

order_status_df = (
    spark.table("retailpulse.gold.gold_delivery")
    .groupBy("order_status")
    .count()
    .withColumnRenamed("count", "orders")
    .orderBy(col("orders").desc())
)

display(order_status_df)

# COMMAND ----------

# DBTITLE 1,Top customer states (report chart data)
from pyspark.sql.functions import col

top_states_df = (
    spark.table("retailpulse.silver.customers")
    .groupBy("customer_state")
    .count()
    .withColumnRenamed("count", "customers")
    .orderBy(col("customers").desc())
    .limit(10)
)

display(top_states_df)