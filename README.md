# Pix MED 2.0 funds recovery demo

A Redpanda demo of MED 2.0 (*Mecanismo Especial de Devolução*, the Pix Special Return Mechanism) funds tracing across three simulated banks. It uses Redpanda Connect for change data capture (CDC), Iceberg-enabled topics for history, and Redpanda SQL to query both.

- Design: [design/pix-med2-demo.md](design/pix-med2-demo.md), including a glossary of Pix/MED terms
- UI mockup: [design/pix-med2-ui-mockup.html](design/pix-med2-ui-mockup.html)
- Scenario notes: [ideas/03-br-pix-med2.md](ideas/03-br-pix-med2.md)

## Status

| Milestone | State |
|---|---|
| M1 Source + CDC | Done, local dev profile |
| M2 Iceberg + Redpanda SQL | Setup script ready ([scripts/byoc_setup.py](scripts/byoc_setup.py)), not yet run on the cluster |
| M3 Recovery engine, M4 Web UI, M5 Bumps on stage | Not started |

## M1: what runs locally

```
simulator (plays the Pix settlement layer)
   │ writes DEBIT + CREDIT legs with the same E2E ID
   ▼
Postgres 17: databases aurora, vento, cerrado      (wal_level=logical)
   │ one postgres_cdc pipeline per bank (same YAML, env per bank)
   ▼
Redpanda Connect: flatten → enrich (sql_select + cache: KYC tier, account age) → route → Avro
   ▼
Redpanda (local, single node) topics: pix_ledger, med_events   +   Schema Registry
   ▼
Redpanda Console at http://localhost:8080
```

| Piece | File |
|---|---|
| Bank schema (`accounts`, `ledger_entries`, `funds_recoveries`, `infraction_reports`) | [db/schema.sql](db/schema.sql) |
| CDC pipeline, one template for all banks | [connect/bank-cdc.yaml](connect/bank-cdc.yaml) |
| Avro schemas | [schemas/](schemas/) |
| Stack | [docker-compose.yml](docker-compose.yml) |
| Simulator | [simulator/med2sim.py](simulator/med2sim.py) |

## Prerequisites

- Docker or Podman with Compose
- [`uv`](https://docs.astral.sh/uv/) (installs Python 3.12 and `psycopg` for the simulator)
- `rpk` for the topic helpers in the Makefile
- A Redpanda enterprise license file for `postgres_cdc`. Default path: `~/.redpanda/redpanda.license`; override with `REDPANDA_LICENSE_FILE` (see [.env.example](.env.example)).

## Run it

```bash
make up
```

```bash
make data
```

```bash
make status
```

```bash
make topics
```

`make data` creates about 6,000 accounts and 90 days of history: about 120,000 transfers and 244,000 ledger rows. It also plants the patterns the recovery engine will find later: a young mule account with many inbound transfers from strangers, an earlier recovery that marked `CER-001982`, a long-lived shop account and the victim's salary history.

Then play the story:

```bash
make scam
```

```bash
make report
```

```bash
make peek-med
```

`make traffic` writes live background transfers until Ctrl+C. `make reset` deletes all data.

## Verified in M1

- Every ledger row reaches `pix_ledger` (244,227 rows in Postgres = 244,227 records in the topic), Avro-encoded through Schema Registry and enriched with `kyc_tier` and `account_opened_at`.
- Both legs of a transfer share the E2E ID as the key, so they land in the same partition.
- Status changes (UPDATEs) on `funds_recoveries` and `infraction_reports` arrive in `med_events`.
- Partial-chain bump: with Cerrado's pipeline stopped during live traffic, its replication slot went inactive and held the WAL (write-ahead log). After restart, the pipeline caught up with no loss.

## Moving to BYOC (M2)

The BYOC cluster needs Redpanda SQL enabled. The setup script enables Iceberg with AWS Glue as the REST catalog.

1. Select the cluster in rpk and log in:

   ```bash
   rpk cloud login
   ```

   ```bash
   rpk cloud cluster select
   ```

2. In `.env`, set `RP_SASL_USER` and `TOPIC_PREFIX` (no dots; see [.env.example](.env.example)).
3. Check the cluster and see the plan. This changes nothing:

   ```bash
   make byoc-plan
   ```

4. Run the setup:

   ```bash
   make byoc-setup
   ```

[scripts/byoc_setup.py](scripts/byoc_setup.py) uses the rpk Cloud token for every call:

| Step | What it does | API |
|---|---|---|
| preflight | rpk is logged in, the current profile is a BYOC cluster, Redpanda SQL is on, and `.env` points at the same cluster | Control Plane API |
| iceberg | Enables Iceberg with AWS Glue as the REST catalog (SigV4 with the cluster's IAM role), following [Query Iceberg Topics using AWS Glue](https://docs.redpanda.com/cloud-data-platform/manage/iceberg/iceberg-topics-aws-glue/). Tables go under `s3://redpanda-cloud-storage-<cluster_id>/iceberg`; `AWS_GLUE_REGION` defaults to the cluster's region | `rpk cluster config set` |
| user | Creates `RP_SASL_USER` with a random SCRAM password and writes it to `.env` | Data Plane API `/v1/users` |
| acls | Write/read on the two topics, read on their schema subjects, idempotent write on the cluster | Data Plane API `/v1/acls` |
| schemas | Registers the Avro schemas as `<topic>-value` | Schema Registry |
| topics | `pix_ledger` and `med_events`: 3 partitions, 3 replicas, 1 h retention, `redpanda.iceberg.mode=value_schema_id_prefix`, 60 s Iceberg lag, Iceberg partitioned by day | Data Plane API `/v1/topics` |
| sql | `CREATE TABLE default_redpanda_catalog=><topic>` for each topic | Redpanda SQL |

The iceberg step sets `iceberg_delete=false`, because Glue doesn't support Redpanda deleting its tables. After deleting a topic, delete its Glue table and S3 files yourself before you create the topic again.

Each step is safe to re-run. Use `ARGS="--steps sql"` to run some steps only, and `ARGS=--rotate-password` to replace the user's password.

Then point the pipelines at the cluster:

```bash
make reset
```

```bash
make up
```

```bash
make data
```

When `.env` sets `RP_BROKERS`, `make up` starts only Postgres and the three pipelines, and the local Redpanda and Console (compose profile `local`) stay off. `make topics`, `make peek-ledger` and `make peek-med` then read the BYOC topics, using the SASL user from `.env`. The reset matters: the old replication slots have already sent the existing rows to the local Redpanda, so new slots are needed to copy everything again.

## Tear down after the demo

Delete the cluster with rpk first. Because the iceberg step sets `iceberg_delete=false`, the demo's Iceberg tables stay in AWS Glue. Their files also stay in S3, unless the bucket was deleted along with the cluster. Then run:

```bash
make byoc-teardown-plan
```

```bash
make byoc-teardown
```

It asks you to type the Glue database name, then deletes:
- the Glue tables for `<TOPIC_PREFIX>pix_ledger` and `<TOPIC_PREFIX>med_events`, including their `~dlq` tables;
- each table's files in S3. Only files under `iceberg_rest_catalog_base_location` are deleted; the script skips any table stored somewhere else;
- the Glue database (`ICEBERG_NAMESPACE`), once it's empty. The shared default database `redpanda` is never deleted.

It reads `.env` and uses your AWS credentials (for example `AWS_PROFILE`), so it works after the cluster is gone. Run it only after the topics are gone: while a topic exists, Redpanda creates its table again. Use `ARGS=--yes` to skip the prompt.
