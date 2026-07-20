"""
Glue ETL job: Pagila rental — raw CSV → curated Parquet
Reads:  s3://<bucket>/raw/rental/
Writes: s3://<bucket>/curated/rental_enriched/
"""
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# ─── Boilerplate: parse job args, init Spark and Glue contexts ──────────
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'BUCKET'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

BUCKET = args['BUCKET']
INPUT  = f"s3://{BUCKET}/raw/rental/"
OUTPUT = f"s3://{BUCKET}/curated/rental_enriched/"

# ─── READ ───────────────────────────────────────────────────────────────
# Pagila's CSV export uses tab as delimiter by default from psql \COPY.
# Adjust delimiter if your export was comma-separated.
df_raw = (spark.read
    .option("header", True)
    .option("delimiter", ",")   # change to "\t" if psql produced tabs
    .csv(INPUT))

print(f"[READ] raw rows = {df_raw.count()}")
print(f"[READ] raw columns = {df_raw.columns}")

# ─── TRANSFORM ──────────────────────────────────────────────────────────
df_typed = (df_raw
    .withColumn("rental_id",    F.col("rental_id").cast("int"))
    .withColumn("rental_date",  F.to_timestamp("rental_date"))
    .withColumn("inventory_id", F.col("inventory_id").cast("int"))
    .withColumn("customer_id",  F.col("customer_id").cast("int"))
    .withColumn("return_date",  F.to_timestamp("return_date"))
    .withColumn("staff_id",     F.col("staff_id").cast("int"))
    # Derive partition column — date only, no timestamp
    .withColumn("rental_dt",    F.to_date("rental_date"))
)

#1 — NULL HANDLING (your named gap)
# rental_date should never be NULL in this dataset. return_date CAN be NULL
# (customer hasn't returned the film yet — active rentals).
null_rental_date = df_typed.filter(F.col('rental_date').isNull()).count()
if null_rental_date > 0:
    print(f'[DQ Warm] dropped {null_rental_date} rows with NULL rental_date')

df_clean = df_typed.filter(F.col('rental_date').isNotNull())

# ─── DATA QUALITY GATE (the Q1 layer) ───────────────────────────────────
input_count  = df_raw.count()
output_count = df_clean.count()
distinct_pk  = df_clean.select("rental_id").distinct().count()
null_pk      = df_clean.filter(F.col("rental_id").isNull()).count()

print(f"[DQ] input={input_count}  output={output_count}  distinct_pk={distinct_pk}  null_pk={null_pk}")

#2 — assert no duplicate primary keys
# If distinct_pk != output_count, we have duplicates. RAISE (don't just print).
# assert ???, f"Duplicate rental_ids detected: {output_count - distinct_pk}"
assert distinct_pk == output_count, (
    f"Duplicate rental_ids detected: "
    f"{output_count - distinct_pk} duplicates in {output_count} rows"
)

#3 — assert we're not writing an empty result
# assert ???, "Curated output is empty — refuse to overwrite good data with nothing"
assert output_count > 0, (
    "Curated output is empty — refusing to overwrite good data with nothing"
)


# ─── WRITE — idempotent by partition ────────────────────────────────────
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

(df_clean.write
    .mode("overwrite")
    .partitionBy("rental_dt")
    .parquet(OUTPUT))

print(f"[WRITE] wrote {output_count} rows partitioned by rental_dt to {OUTPUT}")

job.commit()
