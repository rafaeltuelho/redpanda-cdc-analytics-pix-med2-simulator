# Pix MED 2.0 funds recovery demo

A Redpanda demo of MED 2.0 (*Mecanismo Especial de Devolução*, the Pix Special Return Mechanism) funds tracing across three simulated banks. It uses Redpanda Connect for change data capture (CDC), Iceberg-enabled topics for history, and Redpanda SQL to query both.

- Design: [design/pix-med2-demo.md](design/pix-med2-demo.md), including a glossary of Pix/MED terms
- UI mockup: [design/pix-med2-ui-mockup.html](design/pix-med2-ui-mockup.html)
- Scenario notes: [ideas/03-br-pix-med2.md](ideas/03-br-pix-med2.md)

## Status

| Milestone | State |
|---|---|
| Milestone 1: Source + CDC | Done; runs locally or against BYOC |
| Milestone 2: Iceberg + Redpanda SQL | Done on BYOC; results in design §10 |
| Milestone 3: Recovery engine | Done: `make recover` and an HTTP API |
| Milestone 4: Web console | Done: `make ui`, verified against BYOC |
| Milestone 5: Bumps on stage | Not started |

## Milestone 1: what runs locally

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
- Node.js 20 or later with npm, for the web console (milestone 4)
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

`make logs` shows one line per CDC event (set `CDC_LOG=false` in `.env` to turn that off, for example before `make data`). The containers and Postgres show times in your laptop's time zone (set `TZ` in `.env` to pick another); stored times don't change, since the ledger columns are `TIMESTAMPTZ`. `make traffic` writes live background transfers until Ctrl+C. `make reset` deletes all data.

## Verified in milestone 1

- Every ledger row reaches `pix_ledger` (244,227 rows in Postgres = 244,227 records in the topic), Avro-encoded through Schema Registry and enriched with `kyc_tier` and `account_opened_at`.
- Both legs of a transfer share the E2E ID as the key, so they land in the same partition.
- Status changes (UPDATEs) on `funds_recoveries` and `infraction_reports` arrive in `med_events`.
- Partial-chain bump: with Cerrado's pipeline stopped during live traffic, its replication slot went inactive and held the WAL (write-ahead log). After restart, the pipeline caught up with no loss.

## Moving to BYOC (milestone 2)

The setup script enables Iceberg with AWS Glue as the REST catalog, then Redpanda SQL if it is off. It can also create the cluster.

**No cluster yet?** Log in with `rpk cloud login`, set AWS credentials (for example `AWS_PROFILE`), check the `CLUSTER_*` settings in [.env.example](.env.example), then:

```bash
make byoc-create-plan
```

```bash
make byoc-create
```

This creates the resource group, network and cluster through the Control Plane API, runs `rpk cloud byoc aws apply` to provision the Redpanda agent in your AWS account, waits until the cluster is ready (30 to 60 minutes; billing starts), selects it in rpk, and then runs every setup step below. It turns on Redpanda SQL only after Iceberg, so Redpanda Cloud links the SQL catalog to Glue right away. If it stops partway, run it again: it reuses what exists.

With no `.env`, `make byoc-create` copies [.env.example](.env.example). If `.env` has settings from earlier runs, it lists their names and offers to replace it with a fresh copy, keeping the old one as `.env.bak-<timestamp>` (gitignored). The default, `N`, keeps it: the old cluster's endpoints and password are replaced anyway, while other leftovers such as `iceberg_rest_catalog_base_location` or `AWS_GLUE_REGION` stay, and the iceberg step stops if they don't fit the new cluster. Without a terminal it keeps `.env`.

`make byoc-setup` makes the same offer when `.env` names a different cluster from the one rpk selects. That can also mean rpk selects the wrong cluster, so the default, `N`, stops and asks you to check with `rpk cloud cluster select`. Both plan targets (`make byoc-create-plan` and `make byoc-plan`) print the same warnings and change nothing.

| Target | Plans |
|---|---|
| `make byoc-create-plan` | Whether a cluster named `CLUSTER_NAME` exists, and the resource group, network and cluster it would create. It stops there; the setup steps need a cluster |
| `make byoc-plan` | The preflight checks against the cluster rpk selects, then each setup step below |

**Existing cluster:**

1. Select the cluster in rpk and log in:

   ```bash
   rpk cloud login
   ```

   ```bash
   rpk cloud cluster select
   ```

2. Optionally, in `.env`, set `TOPIC_PREFIX` (no dots) and `RP_SASL_USER` (default `med2-connect`); see [.env.example](.env.example).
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
| preflight | rpk is logged in, the current profile is a BYOC cluster, and `.env` points at the same cluster | Control Plane API |
| iceberg | Enables Iceberg with AWS Glue as the REST catalog (SigV4 with the cluster's IAM role), following [Query Iceberg Topics using AWS Glue](https://docs.redpanda.com/cloud-data-platform/manage/iceberg/iceberg-topics-aws-glue/). Tables go under `s3://redpanda-cloud-storage-<cluster_id>/iceberg`; `AWS_GLUE_REGION` defaults to the cluster's region | `rpk cluster config set` |
| rpsql | Enables Redpanda SQL (`RPSQL_REPLICAS` nodes) if it is off, after Iceberg, and writes `RPSQL_URL` to `.env` | Control Plane API |
| user | Creates `RP_SASL_USER` (default `med2-connect`) with a random SCRAM password and writes both to `.env` | Data Plane API `/v1/users` |
| acls | Write/read on the two topics, read on their schema subjects, idempotent write on the cluster | Data Plane API `/v1/acls` |
| schemas | Registers the Avro schemas as `<topic>-value` | Schema Registry |
| topics | `pix_ledger` and `med_events`: 3 partitions, 3 replicas, 1 h retention, `redpanda.iceberg.mode=value_schema_id_prefix`, 60 s Iceberg lag, Iceberg partitioned by day | Data Plane API `/v1/topics` |
| sql | `CREATE TABLE default_redpanda_catalog=><topic>` for each topic | Redpanda SQL |
| sqlauth | Creates role `med2-demo-sql` (SQL: Manage) and service account `med2-demo-sql-<cluster_id>`, bound to that role on this cluster only. Writes `RPSQL_CLIENT_ID` and `RPSQL_CLIENT_SECRET` to `.env`, then logs in with them and reads `pix_ledger`. The first login can take a minute while Redpanda Cloud provisions the SQL user | Control Plane API `/v1/roles`, `/v1/service-accounts`, `/v1/role-bindings`; Redpanda SQL |

The iceberg step sets `iceberg_delete=false`, because Glue doesn't support Redpanda deleting its tables. After deleting a topic, delete its Glue table and S3 files yourself before you create the topic again.

Each step is safe to re-run. Use `ARGS="--steps sql"` to run some steps only, and `ARGS=--rotate-password` to replace the user's password and the service account's secret.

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

`make up` checks four things first ([scripts/preflight-up.sh](scripts/preflight-up.sh)), and stops with what to fix:
- No connection setting is exported in your shell with a value that differs from `.env`. Compose prefers shell variables over `.env`, so a stale export would point the pipelines at the wrong cluster.
- On BYOC, `.env` has the SASL password and mechanism and the Schema Registry URL. The SASL user defaults to `med2-connect` and `TOPIC_PREFIX` to empty.
- No orphan volumes: if the stack's volumes (`med2_pgdata`, `med2_rpdata`) exist but none of its containers do, as after `make down` or a stack from an earlier session, it lists them with their creation dates and where their bank data was streamed, then asks whether to delete them. The default, `N`, keeps them. Deleting them gives new containers empty databases, so run `make data` after `make up`. Without a terminal it keeps them and says so.
- The banks' Postgres was last streamed to the same cluster that `.env` names now. If it wasn't, run `make reset` first (or delete the orphan volumes at the prompt). `make up` records the target in `.stack-target` (gitignored), and `make reset` deletes it.

`SKIP_PREFLIGHT=1 make up` skips the checks.

## Milestone 2: Iceberg and Redpanda SQL (verified on BYOC)

After `make byoc-setup` and `make data`:

- All 243,955 ledger rows are queryable as `default_redpanda_catalog=>dev_pix_ledger`, and Iceberg writes them to S3 as Parquet under `iceberg/med2/`, one file per topic partition per day.
- `WITH RECURSIVE` isn't supported (Redpanda SQL 1.5.3 returns a syntax error), so the trace runs one query per hop.
- Each trace hop (a self-join of `pix_ledger` on the end-to-end ID) takes about 400 ms.

The full results are in [design §10](design/pix-med2-demo.md#10-open-questions-to-verify-early-milestone-2).

## Milestone 3: the recovery engine

[app/](app/) plays DICT (the BCB directory that runs MED) through every MED 2.0 stage. It reads only through Redpanda SQL, and acts only by writing to the banks' Postgres, as each bank's MED back office would. Each action counts as done once CDC brings it back into the topics.

| Stage | What the engine does | Where |
|---|---|---|
| Instauração | Finds the recovery Aurora opened, in `med_events` | Redpanda SQL |
| Rastreio | Follows the money one hop per query, with FIFO taint shares and the four DICT parameters | Redpanda SQL ([trace.py](app/med2/trace.py)) |
| Priorização | Scores each account from 90 days of history and earlier MED marks | Redpanda SQL ([priority.py](app/med2/priority.py)) |
| Bloqueio | Sends NIs; each bank blocks `min(available balance, amount)` | Bank Postgres, confirmed via CDC |
| Análise | Each bank agrees or disagrees; only branches connected to the root stay refundable | Bank Postgres, confirmed via CDC |
| Devolução, Conclusão | Refunds in sequence (the root's receiver first), releases leftover blocks, closes the case | Bank Postgres, confirmed via CDC |

Play the story:

```bash
make scam
```

```bash
make report
```

```bash
make recover
```

`make scam` first resets Ana and the mules to their starting balances, so every run gives the same numbers. Ana starts each scam on R$12,480 and ends it on R$11,230, which is what her app shows at step 1 of the next run. It plays at 10× speed; pass `ARGS="--speed 50"` to go faster, or `--leg-delay` to change the seconds between a transfer's two legs (default 0.3). `make recover` prints each stage, its Redpanda SQL statements and their latency. Use `ARGS=--sql` to print the full SQL, and `ARGS="--reject CER-001982"` to have Cerrado reject M2's NI.

To learn the flow stage by stage, with the data each stage reads and writes, follow [docs/engine-walkthrough.md](docs/engine-walkthrough.md). For the story behind it, scene by scene, read [docs/med2-explained.md](docs/med2-explained.md). `make sql` opens psql on Redpanda SQL, and `make pg BANK=vento` on one bank's Postgres.

Verified on BYOC:
- **Happy path:** R$3,750 of R$5,000 recovered (75%); MED 1.0 would have recovered R$250 (5%). The shop's R$450 isn't prioritized, and the R$1,000 cash-out is lost.
- **Cerrado rejects M2's NI:** R$1,750 recovered (35%). M4 still has its NI, but its branch is cut off from the root, so its block is released.
- CDC confirms each stage within about 0.5 to 1.5 s.

`make api` serves the same stages over HTTP on port 8000, for the web UI in milestone 4:

| Endpoint | |
|---|---|
| `GET /api/recoveries` | Recoveries as DICT sees them |
| `GET /api/recoveries/{id}` | The case: trace graph, scores, NIs, events, summary |
| `POST /api/recoveries/{id}/trace` | Body: trace parameters (`min_transaction_amount`, `max_transactions`, `hop_window_s`, `max_hops`) |
| `POST /api/recoveries/{id}/prioritize`, `/block`, `/refund` | One stage each |
| `POST /api/recoveries/{id}/analysis` | Body: `{"reject": ["CER-001982"]}` |
| `POST /api/recoveries/{id}/run` | Every stage |
| `GET /api/queries?since=N` | Every Redpanda SQL statement run so far, with latency and row count |

The engine and `make sql` log in to Redpanda SQL with the service account in `RPSQL_CLIENT_ID` / `RPSQL_CLIENT_SECRET`, which the setup's sqlauth step creates. Without them they fall back to `rpk cloud auth token`, which expires after a few hours and stops the demo until you run `rpk cloud login`. Restart `make api` after the step writes them. The teardown deletes the service account, and the role once nothing else uses it.

## Milestone 4: the web console

[ui/](ui/) is the presenter's console from the [mockup](design/pix-med2-ui-mockup.html): React, Vite and a hand-drawn SVG (scalable vector graphics) money trail, served by the engine's API. Every step calls the API for real, and nothing on screen is scripted:

```bash
make ui
```

To rehearse the demo step by step, with what to say at each one, follow [docs/demo-walkthrough.md](docs/demo-walkthrough.md).

Then open http://localhost:8000. `make ui` installs the npm packages the first time, builds [ui/dist](ui/), and starts the API, which serves it. Once it's built, `make api` serves it too. For UI work, `make ui-dev` runs Vite with hot reload on http://localhost:5173 and sends `/api` to `make api` (set `MED2_API` to use another address).

Press → or Space for the next step, `B` for the App panel (Ana's app and the bank analysts; hidden at first), `F` for the data-flow drawer, `Q` for the SQL inspector, `C` for the CDC event ticker (hidden at first; it scrolls back through the last 300 records) `A` for the Architecture tab and `P` for its Components panel (hidden at first). Once the scam has played, **Report a scam (MED)** in Ana's app moves to Instauração, the same as →. **EN / PT** in the header switches the console between English and Brazilian Portuguese (pt-BR); `?lang=pt-BR` in the URL opens it in Portuguese, and the browser remembers the last choice. Each card in the SQL inspector has a **copy** button that copies the statement with its parameters filled in, ready to paste into `make sql`. Ctrl+C stops the server, its open event streams and the background traffic within a few seconds.

| Step | What it calls | What you see |
|---|---|---|
| 1. A normal day | `POST /api/story/traffic` (the simulator's `traffic`, 2 transfers/s) | The victim's balance and latest entries, from Redpanda SQL; background CDC records in the ticker and the diagrams |
| 2. The scam | `POST /api/story/scam` (`make scam`, at 10× speed, about 30 s) | Each hop appears as the simulator writes it |
| 3. Instauração | `POST /api/story/report` (`make report`), which waits until CDC brings the recovery into `med_events` | The case, contested R$5,000, the root edge tainted |
| 4. Rastreio | `POST .../trace` with the parameters from the SQL drawer | The trail, hop by hop, with one Redpanda SQL query per hop in the inspector. Change a parameter (say `MaxHops` 1) and re-run |
| 5. Priorização + Bloqueio | `POST .../prioritize`, then `.../block` | History badges and scores (hover a card); NIs in each bank's back office; blocks confirmed via CDC |
| 6. Análise | `POST .../analysis` with the rejects you picked | Agree or reject each NI, then send; rejecting `CER-001982` disconnects M4's branch |
| 7. Devolução + Conclusão | `POST .../refund` | Refunds land one at a time; 75% against 5% for MED 1.0 (35% after the reject) |

**New run** forgets the case, empties the SQL panel and starts again at step 1. The data stays, and the next scam resets Ana's and the mules' balances. Reloading the page picks the story up where it was, as long as the API keeps running. The engine keeps cases in memory, so restarting the API forgets them.

How the live parts work ([app/med2/story.py](app/med2/story.py)):
- **Event stream:** `GET /api/stream` sends server-sent events (SSE): CDC records, every Redpanda SQL statement the engine runs, the scam's hops, and stats.
- **CDC ticker:** a thread polls Redpanda SQL about once a second for new records in both topics, by Kafka record timestamp (`(redpanda)."timestamp"`), and drops what it already sent by partition and offset. The ticker, the diagrams' particles and the lane noise in the money trail are those records. Each debit draws an arc from the payer's lane to the payee's, so a Pix between banks crosses lanes (about two in three of the simulator's transfers) and a book transfer stays inside one. A poll takes about 200 to 300 ms.
- **Iceberg count:** every 15 s, the rows older than the topic retention (`RETENTION_MS`, 1 h), which only Iceberg still holds (design §10.2).

Verified on BYOC (30 Nov 2026), three runs in the browser plus `make recover`: 75% / 5% with every NI accepted, 35% with Cerrado rejecting M2's NI, and a re-trace with `MaxHops` 1 that stops after M1's three transfers.

## Tear down after the demo

One command deletes the BYOC cluster and everything the demo left behind, with no Cloud UI. It acts on the cluster the rpk profile selects (`rpk cloud cluster select`), and refuses if `.env` points at a different cluster. See what it would delete first:

```bash
make byoc-teardown-plan
```

```bash
make byoc-teardown
```

It asks you to type the cluster name, then runs these steps in order (the order the Redpanda docs give for deleting a BYOC cluster):

| Step | What it deletes | How |
|---|---|---|
| cluster | The cluster. It waits until only the agent is left (`STATE_DELETING_AGENT`), so the topics are gone and Redpanda can't recreate Iceberg tables | Control Plane API `DELETE /v1/clusters/{id}` |
| glue | The Glue tables for `<TOPIC_PREFIX>pix_ledger` and `<TOPIC_PREFIX>med_events`, including their `~dlq` tables, and their files in S3. The iceberg step sets `iceberg_delete=false`, so Redpanda leaves these behind. Only files under the Iceberg base location in this cluster's own bucket are deleted. The Glue database (the Iceberg namespace) goes once it's empty; the shared default `redpanda` never does | AWS API (your AWS credentials) |
| agent | The Redpanda agent and VPC in your AWS account | `rpk cloud byoc aws destroy` |
| network | The cluster's network, unless another cluster uses it | Control Plane API |
| resource group | Only if it is the demo's own (`CLUSTER_RESOURCE_GROUP`, default `med2-demo`) and nothing else is in it | Control Plane API |

Deleting the cluster and destroying the agent take a while; the script waits and prints each state change. If a step fails, fix the cause and run `make byoc-teardown` again: it picks up where it stopped. `ARGS=--yes` skips the prompt. `ARGS=--keep-cluster` runs the glue step only, for a cluster you deleted some other way.

The glue and agent steps use your AWS credentials (for example `AWS_PROFILE`). When it's done, stop the local stack with `make down`. `.env` still holds the deleted cluster's endpoints and password until `make byoc-create` replaces them.
