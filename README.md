# aws-coingecko-api

## Overview
This repo is a blueprint for showcasing AWS ELT skills using:

- **Storage:** S3 (raw + curated zones)
- **Processing:** EMR (Spark/EMR Serverless)
- **Warehouse:** Redshift **or** MotherDuck **or** Snowflake
- **Provisioning:** Terraform
- **Ingestion:** AWS Lambda (Python) calling the CoinGecko API

The goal is to demonstrate an end-to-end pipeline: **ingest → land in S3 → process on EMR → load to a warehouse → serve analytics**.

## Reference Architecture
1. **Lambda** fetches CoinGecko data on a schedule (EventBridge).
2. **Raw data** is stored in **S3** (`s3://<bucket>/raw/coins=.../dt=...`).
3. **EMR** (Spark) reads raw data, transforms/normalizes, writes to **S3 curated** (`s3://<bucket>/curated/...`).
4. **Warehouse** loads curated data:
   - **Redshift** via `COPY` from S3
   - **Snowflake** via external stage + `COPY INTO`
   - **MotherDuck** via DuckDB + `COPY`/`ATTACH` from S3 (or sync to local DuckDB + MotherDuck import)
5. **Analytics** via BI tool or SQL notebooks.

## Terraform: Project Layout (Suggested)
```
infra/
  modules/
    s3/
    lambda/
    emr/
    eventbridge/
    iam/
    redshift/          # optional
    snowflake/         # optional (may be mostly SQL + secrets)
  envs/
    dev/
    prod/
```

**Core Terraform resources**
- S3 buckets: `raw`, `curated`, `logs`
- Lambda (Python runtime)
- EventBridge rule for scheduled ingestion
- IAM roles/policies for Lambda and EMR
- EMR cluster or EMR Serverless application
- Optional: Redshift cluster + subnet group + security groups

## Lambda (Python) to call CoinGecko
Below is a minimal Lambda handler that fetches market data and writes it to S3.

```python
import json
import os
from datetime import datetime, timezone

import boto3
import requests

s3 = boto3.client("s3")
BUCKET = os.environ["BUCKET"]

COINGECKO_URL = "https://api.coingecko.com/api/v3/coins/markets"


def handler(event, context):
    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 250,
        "page": 1,
        "sparkline": "false",
    }
    resp = requests.get(COINGECKO_URL, params=params, timeout=30)
    resp.raise_for_status()
    data = resp.json()

    now = datetime.now(timezone.utc)
    key = f"raw/coins=markets/dt={now:%Y-%m-%d}/data_{now:%H%M%S}.json"

    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(data).encode("utf-8"),
        ContentType="application/json",
    )

    return {"statusCode": 200, "s3_key": key, "records": len(data)}
```

**Notes**
- Prefer a **shared VPC endpoint** (or NAT) for external API access.
- Add retries/backoff if CoinGecko rate limits.
- Use **Secrets Manager** if you need a CoinGecko API key (Pro tier).

## EMR Processing (Spark)
Example flow:
1. Read JSON from `s3://<bucket>/raw/coins=markets/`.
2. Normalize fields (flatten nested objects, cast types).
3. Write to `s3://<bucket>/curated/coins/` as **Parquet**.

Optional Spark partitioning:
- `partitionBy("dt")` to optimize warehouse loads.

## Loading to Warehouses
### Redshift
- Create table schema in Redshift.
- Load with:
  ```sql
  COPY coins
  FROM 's3://<bucket>/curated/coins/'
  IAM_ROLE 'arn:aws:iam::<acct>:role/<redshift-role>'
  FORMAT AS PARQUET;
  ```

### Snowflake
- Create external stage pointing to S3.
- Load with:
  ```sql
  COPY INTO coins
  FROM @s3_stage/coins/
  FILE_FORMAT = (TYPE = PARQUET);
  ```

### MotherDuck
- Use DuckDB to read Parquet from S3 and push to MotherDuck:
  ```sql
  INSTALL httpfs; LOAD httpfs;
  CREATE TABLE coins AS
  SELECT * FROM read_parquet('s3://<bucket>/curated/coins/*.parquet');
  ```

## Recommended Demonstration Steps
1. **Provision infra** using Terraform.
2. **Trigger Lambda** manually or via EventBridge.
3. **Verify S3 raw** data.
4. **Run EMR job** (Spark) to curate.
5. **Load to warehouse** (choose Redshift, Snowflake, or MotherDuck).
6. **Query results** to showcase analytics.

## Extras to Highlight Skills
- **Observability:** CloudWatch Logs + metrics + EMR step logs.
- **Data quality:** basic checks in Spark (nulls, ranges).
- **Cost control:** EMR autoscaling; S3 lifecycle policies.
- **Security:** least-privilege IAM, KMS for S3, VPC endpoints.

## Next Steps
- Add Terraform modules and pipeline code into `infra/` and `src/`.
- Add EMR Spark job in `jobs/`.
- Add a warehouse loader script or SQL.
