# IAM Policies

This folder contains the IAM role and policy definitions used by
the pipeline. Both Glue services (ETL + Crawler) assume a single
role, which is granted just enough permissions to read raw data,
write curated data, and register table metadata in the Glue Catalog.

## Files

| File | Purpose |
|---|---|
| `glue-etl-trust.json` | Trust policy — who can assume this role |
| `glue-etl-permissions.json` | Permissions policy — what this role can do |

## The role: `glue-pagila-etl-role`

**Assumed by:**
- Glue ETL Job (`pagila-rental-etl`)
- Glue Crawler (`rental-enriched-crawler`)

**Not used by:** Athena (uses the caller's IAM identity, not this role)

### Trust policy

Allows the AWS Glue service principal (`glue.amazonaws.com`)
