# Pix MED 2.0 funds recovery demo

A Redpanda demo of MED 2.0 (*Mecanismo Especial de Devolução*, the Pix Special Return Mechanism) funds tracing across three simulated banks. It uses Redpanda Connect for change data capture (CDC), Iceberg-enabled topics for history, and Redpanda SQL to query both.

- Design: [design/pix-med2-demo.md](design/pix-med2-demo.md), including a glossary of Pix/MED terms
- UI mockup: [design/pix-med2-ui-mockup.html](design/pix-med2-ui-mockup.html)
- Scenario notes: [ideas/03-br-pix-med2.md](ideas/03-br-pix-med2.md)

## Status

| Milestone | State |
|---|---|
| M1 Source + CDC | Done, local dev profile |
| M2 Iceberg + Redpanda SQL | Waiting for the BYOC cluster |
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

Set the `RP_*` and `SR_*` variables in `.env` (see [.env.example](.env.example)) and restart the pipelines. The topics and schemas must also exist on the BYOC cluster with Iceberg enabled; that setup is part of M2.
