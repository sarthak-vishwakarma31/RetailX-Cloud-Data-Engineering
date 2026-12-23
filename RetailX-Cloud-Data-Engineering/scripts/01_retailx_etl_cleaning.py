
import sys
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

BUCKET = "retailx-project-2026-data"

SOURCE = f"s3://{BUCKET}/processed/sales/"
CLEAN = f"s3://{BUCKET}/processed/cleaned_sales/"
QUARANTINE = f"s3://{BUCKET}/quarantine/sales/"
REJECTED = f"s3://{BUCKET}/processed/rejected_sales_duplicates/"
REPORT = f"s3://{BUCKET}/reconciliation/sales_quality_summary/"

print("Reading processed sales...")
df = spark.read.parquet(SOURCE)

total_rows = df.count()

# Business columns used to identify identical records.
business_columns = [
    "transaction_ts",
    "store_id",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount_pct",
    "payment_method",
    "channel",
    "gross_amount",
    "net_amount"
]

# Create a stable comparison hash.
df = df.withColumn(
    "business_hash",
    F.sha2(
        F.to_json(
            F.struct(*[F.col(c) for c in business_columns])
        ),
        256
    )
)

# Identify conflicting transaction IDs.
duplicate_groups = (
    df.groupBy("transaction_id")
      .agg(
          F.count("*").alias("occurrences"),
          F.countDistinct("business_hash").alias("versions")
      )
)

conflicting_ids = (
    duplicate_groups
    .filter(F.col("versions") > 1)
    .select("transaction_id")
    .withColumn("is_conflicting", F.lit(True))
)

df = df.join(conflicting_ids, "transaction_id", "left")

df = df.withColumn(
    "is_conflicting",
    F.coalesce(F.col("is_conflicting"), F.lit(False))
)

# Rank identical copies so only one can be retained.
window = Window.partitionBy("transaction_id").orderBy(
    F.col("source_file").asc()
)

df = df.withColumn(
    "duplicate_rank",
    F.row_number().over(window)
)

# Validate numeric fields.
df = (
    df
    .withColumn(
        "quantity_num",
        F.expr("try_cast(quantity AS INT)")
    )
    .withColumn(
        "price_num",
        F.expr("try_cast(unit_price AS DECIMAL(18,2))")
    )
)

df = df.withColumn(
    "invalid_quantity",
    F.col("quantity_num").isNull() |
    (F.col("quantity_num") <= 0)
)

df = df.withColumn(
    "invalid_price",
    F.col("price_num").isNull() |
    (F.col("price_num") < 0)
)

# Assign exactly one disposition to every source row.
df = df.withColumn(
    "disposition",
    F.when(
        F.col("is_conflicting"),
        F.lit("QUARANTINE_CONFLICTING_DUPLICATE")
    ).when(
        F.col("invalid_quantity") | F.col("invalid_price"),
        F.lit("QUARANTINE_INVALID_NUMERIC_VALUE")
    ).when(
        F.col("duplicate_rank") > 1,
        F.lit("REJECT_IDENTICAL_DUPLICATE")
    ).otherwise(
        F.lit("ACCEPTED")
    )
)

# Separate outputs.
clean_df = df.filter(
    F.col("disposition") == "ACCEPTED"
)

quarantine_df = df.filter(
    F.col("disposition").startswith("QUARANTINE")
)

rejected_df = df.filter(
    F.col("disposition") == "REJECT_IDENTICAL_DUPLICATE"
)

# Remove temporary columns from output.
temporary_columns = [
    "business_hash",
    "is_conflicting",
    "duplicate_rank",
    "invalid_quantity",
    "invalid_price",
    "disposition"
]

clean_df = (
    clean_df
    .drop(*temporary_columns)
    .drop("quantity", "unit_price")
    .withColumnRenamed("quantity_num", "quantity")
    .withColumnRenamed("price_num", "unit_price")
)

# Persist outputs.
clean_df.write.mode("overwrite").parquet(CLEAN)

quarantine_df.write.mode("overwrite").parquet(QUARANTINE)

rejected_df.write.mode("overwrite").parquet(REJECTED)

# Reconciliation counts.
accepted_count = clean_df.count()
quarantined_count = quarantine_df.count()
rejected_count = rejected_df.count()

summary = [{
    "source_rows": total_rows,
    "accepted_rows": accepted_count,
    "quarantined_rows": quarantined_count,
    "rejected_duplicate_rows": rejected_count,
    "accounted_rows": (
        accepted_count + quarantined_count + rejected_count
    )
}]

report_df = spark.createDataFrame(summary)

report_df.write.mode("overwrite").parquet(REPORT)

print("========== RETAILX SALES CLEANING SUMMARY ==========")
print("Source rows:", total_rows)
print("Accepted rows:", accepted_count)
print("Quarantined rows:", quarantined_count)
print("Rejected duplicate rows:", rejected_count)
print("Accounted rows:", accepted_count + quarantined_count + rejected_count)

if total_rows != accepted_count + quarantined_count + rejected_count:
    raise Exception("RECONCILIATION FAILED: Row counts do not match!")

print("SALES CLEANING COMPLETED SUCCESSFULLY")

job.commit()
