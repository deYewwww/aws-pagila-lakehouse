# IAM Policies

This folder contains the IAM role and policy definitions used by
the pipeline. All Glue services (ETL + Crawler) assume a single
role, which is granted just enough permissions to read raw data,
write curated data, and register table metadata.

## Files

| File | Purpose |
|---|---|
| `glue-etl-trust.json` | Trust policy — who can assume this role |
| `glue-etl-permissions.json` | Permissions policy — what this role can do |

## The role: `AWSGlueServiceRole-JJ`

**Assumed by:** Glue ETL Job + Glue Crawler
**Not used by:** Athena (uses caller's IAM identity)

### Trust policy

Allows the AWS Glue service principal (`glue.amazonaws.com`) to
assume this role via `sts:AssumeRole`. Without this, Glue cannot
"become" the role and would fail every job with
`Service is unable to assume provided role`.

### Permissions policy (inline)

Grants the minimum required for this pipeline:

- **S3 read** on `raw/` — for source ingestion
- **S3 read + write** on `curated/` — for Parquet output
- **S3 list** on the bucket — for path enumeration
- **CloudWatch Logs** — for job log emission

Attached alongside the AWS-managed `AWSGlueServiceRole` policy,
which grants the Glue Catalog write actions (`glue:BatchCreatePartition`,
`glue:BatchGetPartition`, `glue:UpdateTable`, etc.) needed by the crawler.

## Why two policies, not one?

- **Inline policy** (`glue-etl-permissions.json`) — scoped to *this
  specific bucket*. Cannot be reused; won't accidentally grant
  access to other projects.
- **Managed policy** (`AWSGlueServiceRole`) — AWS-curated,
  least-privilege for Glue Catalog operations. Rewriting it inline
  would mean maintaining a copy of AWS's own security guidance.

Combining them = project-specific S3 scope + AWS-blessed catalog access.

## How to deploy

    # 1. Create role with trust policy
    aws iam create-role \
        --role-name AWSGlueServiceRole-JJ \
        --assume-role-policy-document file://glue-etl-trust.json

    # 2. Attach the AWS-managed catalog policy
    aws iam attach-role-policy \
        --role-name AWSGlueServiceRole-JJ \
        --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole

    # 3. Attach the inline S3 policy (bucket-scoped)
    aws iam put-role-policy \
        --role-name AWSGlueServiceRole-JJ \
        --policy-name glue-etl-permissions \
        --policy-document file://glue-etl-permissions.json

## Security notes

- **Bucket ARN is hardcoded** in `glue-etl-permissions.json`. To
  reproduce, replace `jj-de-pagila-sg-<id>` with your own bucket name.
- **No wildcards on account or region** — role is scoped to a
  specific bucket. Least privilege.
- **No credentials committed.** This role is assumed by AWS
  services, not by IAM users. No access keys exist.