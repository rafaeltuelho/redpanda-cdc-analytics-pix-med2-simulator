# AWS Glue table optimization for the demo's Iceberg tables

How to turn on AWS Glue's managed table optimization (compaction and snapshot retention) for the Iceberg tables that Redpanda writes through the Glue Iceberg REST (representational state transfer) catalog, and what we found when we did it on the BYOC (Bring Your Own Cloud) cluster on 2 December 2026.

## Why

Redpanda commits a new Iceberg snapshot for each batch it writes, so the tables fill up with small Parquet files. On 2 December 2026, `pix_ledger` held 820 data objects totalling 27 MB, about 33 KB each, and 129 snapshots in 54 hours (about one commit every 25 minutes on average). Compaction rewrites the small files into larger ones, which helps the Redpanda SQL hop queries that read the Iceberg history.

## Set it per table, never on the catalog

The Glue console also offers optimization on the **AWSDataCatalog** catalog page (*Table maintenance* tab). That setting applies to every Iceberg table in the account's default catalog. The AWS account may hold other workloads' Iceberg tables, and orphan file deletion removes files from their table locations, so don't use it.

Set it on each of the demo's tables instead: **Data Catalog → Databases → `<ICEBERG_NAMESPACE>` → table → Table optimization**. In the cluster we tested, the namespace is `med2`, and the tables are `pix_ledger` and `med_events`.

## The IAM role

Glue needs an IAM (Identity and Access Management) role it can assume.

**Don't reuse the BYOC cluster's roles.** Redpanda's own workloads are the ones trusted to assume them, not `glue.amazonaws.com`, so they don't work here. Widening their trust policy would also change resources that Redpanda's setup and teardown own.

Create a dedicated role instead. We used `glue-redpanda-iceberb-tables`.

### Trust policy

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": { "Service": "glue.amazonaws.com" },
    "Action": "sts:AssumeRole",
    "Condition": { "StringEquals": { "aws:SourceAccount": "<account_id>" } }
  }]
}
```

The `aws:SourceAccount` condition is optional. It stops another account's Glue from using the role.

### Permissions (inline policy)

The S3 (Simple Storage Service) statements cover only the Iceberg base location (`s3://redpanda-cloud-storage-<cluster_id>/iceberg` by default; see `iceberg_rest_catalog_base_location` in `scripts/byoc_setup.py`). The same bucket holds the cluster's tiered storage, and this scope means no optimizer can ever delete under it.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "IcebergFilesUnderBaseLocationOnly",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::redpanda-cloud-storage-<cluster_id>/iceberg/*"
    },
    {
      "Sid": "ListIcebergPrefixOnly",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::redpanda-cloud-storage-<cluster_id>",
      "Condition": { "StringLike": { "s3:prefix": ["iceberg/*", "iceberg"] } }
    },
    {
      "Sid": "DemoNamespaceTables",
      "Effect": "Allow",
      "Action": ["glue:GetCatalog", "glue:GetDatabase", "glue:GetTable", "glue:UpdateTable"],
      "Resource": [
        "arn:aws:glue:<region>:<account_id>:catalog",
        "arn:aws:glue:<region>:<account_id>:database/<ICEBERG_NAMESPACE>",
        "arn:aws:glue:<region>:<account_id>:table/<ICEBERG_NAMESPACE>/*"
      ]
    },
    {
      "Sid": "OptimizerLogs",
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:<region>:<account_id>:log-group:/aws-glue/iceberg-*"
    }
  ]
}
```

If the bucket is encrypted with a customer-managed KMS (Key Management Service) key, add `kms:Decrypt` and `kms:GenerateDataKey` on that key.

### The 403 we hit, and the fix

Enabling compaction first failed with:

> The provided IAM Role ... does not have the proper IAM permissions to call Glue APIs ... (Status Code: 403; Error Code: AccessDeniedException)

The policy named the database `redpanda` (the script's default namespace), but the cluster's tables were in `med2`. Changing both Glue ARNs to `database/med2` and `table/med2/*` fixed it.

- **Lake Formation wasn't involved.** The account is in IAM-only mode: `IAM_ALLOWED_PRINCIPALS` has `ALL` on new databases and tables, and no S3 locations are registered. So IAM permissions are enough and no Lake Formation grants are needed.
- **If Lake Formation does govern a future namespace,** the role will also need Lake Formation grants on the tables and `lakeformation:GetDataAccess`.

Commands to inspect a role:

```bash
aws iam get-role --role-name <role> --query 'Role.AssumeRolePolicyDocument'
aws iam list-role-policies --role-name <role>
aws iam get-role-policy --role-name <role> --policy-name <policy>
aws glue get-databases --query 'DatabaseList[].Name'
aws lakeformation get-data-lake-settings
```

## Which optimizers to turn on

| Optimizer | Recommendation | Why |
|---|---|---|
| Compaction | **On** | Fewer, larger files for Redpanda SQL to read. Default settings: bin-pack strategy, runs once a table has at least 100 data files |
| Snapshot retention | **On** | Without it, compaction only adds files: the old small files stay referenced by older snapshots, and nothing is deleted. Default settings keep snapshots for 5 days and at least 1. Redpanda SQL reads only the current snapshot and nothing in the demo uses time travel, so a short retention is safe. To start cleaning sooner, choose *Customize settings* and set 1 day |
| Orphan file deletion | **Off for now** | It deletes files under the table location that are older than 3 days and not referenced by any snapshot. Redpanda writes data files before committing them, and we haven't checked that the 3-day threshold is always safe against that. Snapshot retention already deletes the files of expired snapshots |

`med_events` had only 76 small files (0.5 MB), under the default compaction threshold, so compaction on it would stay idle.

## Running a compaction now

Glue has no "run now" for managed compaction: the CLI (command-line interface) has `create-`, `get-`, `update-`, `delete-table-optimizer` and `list-table-optimizer-runs`, but no start command. Glue decides when to run.

Watch for runs:

```bash
aws glue list-table-optimizer-runs --catalog-id <account_id> --database-name med2 --table-name pix_ledger --type compaction
```

To compact by hand, run this in Athena in the cluster's region:

```sql
OPTIMIZE med2.pix_ledger REWRITE DATA USING BIN_PACK;

-- check the result: files in the current snapshot
SELECT count(*) AS files, sum(file_size_in_bytes) / 1048576.0 AS mb
FROM "med2"."pix_ledger$files";
```

- **Commit conflicts:** if Redpanda commits during the rewrite, Athena's commit can fail with a conflict. Run it again. Don't run it while a Glue compaction is running.
- **Checking the result:** the S3 object count doesn't drop after a compaction, because the old files are still referenced by old snapshots until snapshot retention expires them. Use the `$files` query to check the result.

## Unverified

- **How long Glue takes to run the first compaction after it's enabled.** On 2 December 2026, `pix_ledger`'s optimizer was enabled with no runs yet.
- **Whether Redpanda expires snapshots on its own tables.** Neither table sets `history.expire.*` properties, and both tables were 54 hours old, younger than the usual 5-day default. If both Redpanda and Glue expire snapshots, the loser of a commit race retries.
- **How Glue compaction interacts with Redpanda's commits over time.** Watch the cluster's Iceberg commit logs and the hop queries for a day after enabling it.
- **Teardown.** It isn't checked whether `scripts/byoc_setup.py --teardown` (which deletes the demo's Glue tables) also removes their optimizers. The teardown doesn't delete the optimizer role, so delete it by hand.
