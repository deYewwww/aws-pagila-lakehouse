# AWS Pagila Lakehouse Pipeline

A production-pattern data lakehouse on AWS. Ingests transactional
data from PostgreSQL (Pagila), transforms with PySpark on AWS Glue,
lands as partitioned Parquet on S3, and serves via Athena.

## Architecture

![Architecture](./architecture.png)

**Flow:** Postgres → Glue ETL (PySpark) → S3 (Hive-partitioned Parquet) → Glue Catalog → Athena

**Design choices:**
- **Storage/compute separation** — data at rest in S3, compute spins up per query. Kill Glue → data survives.
- **Medallion pattern** — raw/ (source dump) → curated/ (typed, validated, deduplicated). Gold layer for business marts is out of scope for v1.
- **Hive-style partitioning** — `rental_dt=2022-05-24/` folders enable partition pruning at query time
- **Parquet + Snappy** — columnar format, ~10x compression vs CSV, enables columnar projection on SELECT

## Why Lakehouse, Not Warehouse

I chose Athena over Redshift for this project. Trade-off analysis:

| Dimension | Athena (chosen) | Redshift Serverless |
|---|---|---|
| Cost at this scale | ~$0.10 total | ~$3-6/session, requires disciplined shutdown |
| Query engine | Trino-based, standard SQL | PostgreSQL-compatible |
| Best for | Ad-hoc analytics, lakehouse | High-concurrency BI, complex joins |

**Use Redshift when:**
- Analyst team runs 100+ concurrent BI queries — Athena's per-query provisioning becomes a bottleneck
- Complex joins across TB-scale fact tables — DISTKEY on join column eliminates the shuffle that Athena would incur
- Latency budget is <1 second — Athena's cold-start is 1-3 seconds

I understand Redshift loading patterns (`COPY`, DISTKEY on join
column, SORTKEY on filter column) but chose the pattern that fits
this workload.

## Data Quality Approach

Silent corruption is the failure mode I designed against. The pipeline
enforces correctness at three layers:

1. **Schema at read** — explicit schema on Glue ETL prevents PySpark
   type inference from silently drifting
2. **Assertion gate** — DQ check inside the Glue job (row count > 0,
   no NULL customer_id) raises before write. Job exits FAILED, not
   SUCCESS-with-bad-data
3. **Athena verification** — three post-write queries checking
   partition pruning, duplicate absence, and source row-count parity

CloudWatch monitors execution health. Data correctness is monitored
by the pipeline author. These are separate concerns.

## Setup

### Prerequisites
- AWS account (Free Plan — no Redshift needed)
- AWS CLI v2 configured for `ap-southeast-1`
- PostgreSQL 16 with the Pagila sample database loaded locally
- Python 3.11+ with `pandas` for local Parquet inspection

### 1. S3 bucket

    aws s3 mb s3://<your-bucket-name> --region ap-southeast-1
    aws s3api put-bucket-versioning --bucket <your-bucket-name> \
        --versioning-configuration Status=Enabled

Bucket structure:

    <bucket>/
    ├── raw/            ← source dump from Postgres
    ├── curated/        ← Glue ETL output (partitioned Parquet)
    └── athena-results/ ← query result cache

### 2. IAM role for Glue

Create `glue-pagila-etl-role` (see `iam/README.md` for full deployment):
- **Managed policy:** `AWSGlueServiceRole` — Glue Catalog write actions
- **Inline policy:** `iam/glue-etl-permissions.json` — bucket-scoped S3 access
- **Trust policy:** `iam/glue-etl-trust.json` — principal `glue.amazonaws.com`

The role is assumed by both the Glue ETL job and the Crawler.

### 3. Source dump

Export the Pagila `rental` table to CSV. Any method works:

    psql -d pagila -c "\COPY (SELECT * FROM rental) TO 'rental.csv' \
        WITH (FORMAT csv, HEADER true)"

Then upload:

    aws s3 cp rental.csv s3://<bucket>/raw/rental/

### 4. Glue ETL job

Deploy `glue_etl/rental_enriched_etl.py` as a Glue job. The script:
- Reads raw CSV with explicit schema (no type inference)
- Applies type coercion and NULL audits
- Runs a DQ assertion gate before write (row count > 0, no NULL `customer_id`)
- Writes compressed Parquet to `s3://<bucket>/curated/rental_enriched/`
  partitioned by `rental_dt`, with `partitionOverwriteMode=dynamic` for
  idempotent reruns

### 5. Glue Crawler

    aws glue create-crawler --name rental-enriched-crawler \
        --role glue-pagila-etl-role \
        --database-name rental_curated \
        --targets '{"S3Targets":[{"Path":"s3://<bucket>/curated/rental_enriched/"}]}' \
        --region ap-southeast-1

    aws glue start-crawler --name rental-enriched-crawler \
        --region ap-southeast-1

Wait for `State: READY` and `LastCrawl.Status: SUCCEEDED`.

### 6. Verify with Athena

Note: `rental_dt` (string) is the partition column derived at ETL
time; `rental_date` (timestamp) is the source column preserved
inside the Parquet files. See `docs/bugs-and-fixes.md` for the
distinction.

Run these three queries in the Athena console
(also saved in `athena/verification_queries.sql`):

    -- 1. Partition pruning — scans ~KB, not MB
    SELECT COUNT(*) FROM rental_curated.rental_enriched
    WHERE rental_dt = '2022-05-24';

    -- 2. No duplicates from re-runs
    SELECT rental_id, COUNT(*) FROM rental_curated.rental_enriched
    GROUP BY rental_id HAVING COUNT(*) > 1;

    -- 3. Row count + NULL audit vs source (expect 16,044)
    SELECT COUNT(*), COUNT(customer_id),
           MIN(rental_date), MAX(rental_date)
    FROM rental_curated.rental_enriched;

Each query's "Data scanned" in the Athena console verifies a mechanism:
partition pruning, columnar projection, and source parity.

## Cost

Total AWS spend: $0.14 (S3 storage + Glue ETL run + Athena scans).

## Lessons Learned

Three bugs from this build worth naming — one for each layer of the debug loop.

### Trust policy vs permissions policy

Hit two IAM failures back-to-back on the same crawler. `unable to assume
provided role` was the trust policy (Glue not listed as principal);
`glue:BatchGetPartition not authorized` was the permissions policy
(no `glue:*` actions attached). **Rule:** trust = who can become the role,
permissions = what the role can do. The IAM error verb tells you which one.

### Silent success is worse than loud failure

`aws glue create-crawler` returned no output, so I assumed it was working.
It wasn't — the first crawl silently FAILED because the role had no
catalog-write permissions, and `LastCrawl.Status` had been reporting FAILED
the whole time. **Rule:** every `create-*` or `start-*` in AWS needs a
paired `get-*` verification. Creation ≠ execution ≠ correctness.

### Diagnose mechanisms, not symptoms

`get-partitions` returned empty. I saw partition folders on S3 and jumped
to a schema-mismatch hypothesis — but the actual cause was the FAILED
crawler run above, which one `get-crawler` call would have surfaced instantly.
**Rule:** before hypothesizing about the data, verify the writer's status
before diagnosing the reader.
