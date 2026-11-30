"""
retail_clean_job.py  --  Glue (PySpark) job: raw/ -> clean/ + rejected/

Job parameters (set in Glue console > Job details > Job parameters):
  --input_path      s3://<bucket>/raw/online_retail_II.csv
  --clean_path      s3://<bucket>/clean/
  --rejected_path   s3://<bucket>/rejected/
  --max_reject_pct  10        (optional, default 10)
"""
import sys
import json

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

# ---------------------------------------------------------------- setup
required = ["JOB_NAME", "input_path", "clean_path", "rejected_path"]
optional = [o for o in ["max_reject_pct"] if f"--{o}" in sys.argv]
args = getResolvedOptions(sys.argv, required + optional)
MAX_REJECT_PCT = float(args.get("max_reject_pct", 10))

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# Spark 4.x turns ANSI mode ON by default: casting "twelve" to int then RAISES
# an error and kills the job. This pipeline needs the opposite: a bad value
# becomes null, so the row lands in rejected/ with a reason instead.
spark.conf.set("spark.sql.ansi.enabled", "false")

# Same idea for dates: a value that does not match the pattern becomes null.
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

# ---------------------------------------------------------------- 1. read
# Everything is read as STRING on purpose. If we let Spark infer types, a bad
# value silently becomes null and we lose the original text. Reading strings
# first lets us keep the raw value and decide what is valid ourselves.
raw = (
    spark.read
    .option("header", True)
    .option("quote", '"')
    .option("escape", '"')      # "" inside a quoted field means one quote
    .csv(args["input_path"])
)

# ------------------------------------------------- 2. schema validation
# Fail fast if the file does not have the columns we expect.
COLUMN_MAP = {
    "Invoice": "invoice_no",
    "StockCode": "stock_code",
    "Description": "description",
    "Quantity": "quantity",
    "InvoiceDate": "invoice_date",
    "Price": "unit_price",
    "Customer ID": "customer_id",
    "Country": "country",
}
missing_cols = set(COLUMN_MAP) - set(raw.columns)
if missing_cols:
    raise ValueError(f"Input file is missing expected columns: {sorted(missing_cols)}")

# Backticks are needed for the column name that contains a space.
raw = raw.select([F.col(f"`{k}`").alias(v) for k, v in COLUMN_MAP.items()])


# ---------------------------------------------------------- 3. standardise
def trim_or_null(col_name):
    """Trim whitespace; turn empty strings into null."""
    t = F.trim(F.col(col_name))
    return F.when(F.length(t) == 0, F.lit(None)).otherwise(t)


raw = raw.select([trim_or_null(c).alias(c) for c in raw.columns])

# ------------------------------------------------------------- 4. type cast
# With ANSI mode off (set above), casting a bad string gives null instead of
# raising an error.
parsed = (
    raw
    .withColumn("quantity_i", F.col("quantity").cast("int"))
    .withColumn("unit_price_d", F.col("unit_price").cast("decimal(12,4)"))
    .withColumn(
        "invoice_ts",
        F.coalesce(
            F.to_timestamp("invoice_date", "yyyy-MM-dd HH:mm:ss"),
            F.to_timestamp("invoice_date", "dd-MM-yyyy HH:mm"),
        ),
    )
    # customer ids may arrive as "13085" or "13085.0"
    .withColumn("customer_id_l", F.col("customer_id").cast("double").cast("long"))
    # Invoice numbers starting with C are cancellations (returns)
    .withColumn("is_cancellation", F.coalesce(F.col("invoice_no").startswith("C"), F.lit(False)))
)

# ------------------------------------------------------ 5. validity rules
# when() chains return the FIRST match, so each bad row gets one reason
# (the first rule it breaks).
reject_reason = (
    F.when(F.col("invoice_no").isNull(), "MISSING_INVOICE")
    .when(F.col("stock_code").isNull(), "MISSING_STOCK_CODE")
    .when(F.col("quantity_i").isNull(), "BAD_QUANTITY")
    .when(F.col("unit_price_d").isNull(), "BAD_PRICE")
    .when(F.col("invoice_ts").isNull(), "BAD_DATE")
    .when(F.col("quantity_i") == 0, "ZERO_QUANTITY")
    .when((F.col("quantity_i") < 0) & (~F.col("is_cancellation")), "NEGATIVE_QTY_NOT_CANCELLATION")
    .when(F.col("unit_price_d") <= 0, "NON_POSITIVE_PRICE")
)

# cache(): we use this DataFrame several times (counts + two writes). Without
# cache, Spark would re-read and re-parse the CSV for every action.
parsed = parsed.withColumn("reject_reason", reject_reason).cache()

rows_in = parsed.count()                                   # ACTION
if rows_in == 0:
    raise ValueError("Input file has no data rows")

rejected = parsed.filter(F.col("reject_reason").isNotNull())
valid = parsed.filter(F.col("reject_reason").isNull())

# --------------------------------------------------------------- 6. dedupe
# Exact duplicates (same values in every business column) are removed and
# counted. They are not "invalid", so they are not sent to rejected/.
dedup_cols = [
    "invoice_no", "stock_code", "description", "quantity_i",
    "invoice_ts", "unit_price_d", "customer_id_l", "country",
]
deduped = valid.dropDuplicates(dedup_cols)                 # wide transformation (shuffle)

# ---------------------------------------------------------- 7. clean output
# Missing customer_id is NOT a reject: the sale still happened. We keep the
# row with customer_id = null and handle it as "unknown customer" in gold.
clean = (
    deduped.select(
        "invoice_no",
        "stock_code",
        "description",
        F.col("quantity_i").alias("quantity"),
        F.col("invoice_ts").alias("invoice_ts"),
        F.col("unit_price_d").alias("unit_price"),
        F.col("customer_id_l").alias("customer_id"),
        "country",
        "is_cancellation",
    )
    .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("invoice_year", F.year("invoice_ts"))
    .withColumn("invoice_month", F.month("invoice_ts"))
    .cache()
)

rows_clean = clean.count()                                 # ACTION
rows_rejected = rejected.count()                           # ACTION
rows_valid = rows_in - rows_rejected
duplicates_removed = rows_valid - rows_clean
reject_pct = round(100.0 * rows_rejected / rows_in, 2)

reject_breakdown = {
    r["reject_reason"]: r["count"]
    for r in rejected.groupBy("reject_reason").count().collect()
}

# -------------------------------------------------- 8. write rejected first
# Written before the threshold check so you can inspect them even if the
# job fails. We keep the ORIGINAL raw text columns plus the reason.
(
    rejected.select(
        "invoice_no", "stock_code", "description", "quantity",
        "invoice_date", "unit_price", "customer_id", "country",
        "reject_reason",
        F.current_timestamp().alias("rejected_at"),
    )
    .write.mode("overwrite").parquet(args["rejected_path"])
)

# --------------------------------------------- 9. data quality gate
metrics = {
    "rows_in": rows_in,
    "rows_rejected": rows_rejected,
    "rows_valid": rows_valid,
    "duplicates_removed": duplicates_removed,
    "rows_clean": rows_clean,
    "reject_pct": reject_pct,
    "reject_breakdown": reject_breakdown,
}
print(json.dumps({"message": "clean_job_metrics", **metrics}))   # goes to CloudWatch

if reject_pct > MAX_REJECT_PCT:
    raise RuntimeError(
        f"Reject rate {reject_pct}% is above the allowed {MAX_REJECT_PCT}%. "
        "Clean output was NOT written."
    )

# ------------------------------------------------------- 10. write clean
# mode("overwrite") deletes existing objects under clean_path first, so the
# Glue role needs s3:DeleteObject. Overwrite also makes re-runs idempotent:
# running the same file twice gives the same result, not doubled data.
(
    clean.write.mode("overwrite")
    .partitionBy("invoice_year", "invoice_month")
    .parquet(args["clean_path"])
)

# ------------------------------------------- 11. verify what was written
written = spark.read.parquet(args["clean_path"]).count()
if written != rows_clean:
    raise RuntimeError(f"Write check failed: expected {rows_clean}, found {written}")

print(json.dumps({"message": "clean_job_success", "rows_written": written}))
job.commit()
