# AGENTS.md

Guidance for coding agents working in this repository.

## What this is

A Redpanda demo of Pix MED 2.0 (*Mecanismo Especial de Devolução*) funds recovery across three simulated Brazilian banks. Three Redpanda pieces carry the story:

- **Redpanda Connect** streams each bank's Postgres ledger with `postgres_cdc`, adds account details from a cached lookup, and encodes the rows as Avro.
- **Iceberg-enabled topics** keep 90 days of history in AWS Glue / S3, longer than the topics keep it.
- **Redpanda SQL** answers each trace hop with one query over both the live topic and the Iceberg history.

## Read these first

| Doc | Use it for |
|---|---|
| [design/pix-med2-demo.md](design/pix-med2-demo.md) | The source of truth: MED 2.0 stages (§2), scope decisions (§3), architecture and schema (§4), tracing rules and the scripted scam (§5), UI (§6), build plan (§9), open questions (§10), glossary (§12) |
| [design/pix-med2-ui-mockup.html](design/pix-med2-ui-mockup.html) | The target UI and the seven story steps, with the exact amounts the demo must reproduce |
| [README.md](README.md) | How to run each milestone, what was verified, BYOC setup and teardown |
| [docs/engine-walkthrough.md](docs/engine-walkthrough.md) | Running one recovery stage by stage through the API, with the SQL to inspect each step. Keep it in sync when the engine's API or output changes |
| [docs/recursive-trace.md](docs/recursive-trace.md) | Why the trace runs one query per hop: the `WITH RECURSIVE` test, and the one-statement trace it would allow, with what that version would still miss |
| [docs/demo-walkthrough.md](docs/demo-walkthrough.md) | The presenter's rehearsal script for the web console: setup, each step's actions and talking points, and the Redpanda SQL queries that bridge the topic and Iceberg. Keep it in sync when the console's steps or the scam's numbers change |
| [docs/med2-explained.md](docs/med2-explained.md) | The story scene by scene, in the walkthrough's order, as source for an animation: real-life Pix, taint, the trace hops, the scores and the numbers. Keep its numbers in sync with the design |
| [ideas/03-br-pix-med2.md](ideas/03-br-pix-med2.md) | The original scenario notes |
| [ideas/MED_2-0_Circuito_Pix-Dia_1.pdf](ideas/MED_2-0_Circuito_Pix-Dia_1.pdf) | The Banco Central do Brasil (BCB) MED 2.0 deck the rules come from |

When the code and the design doc disagree, fix one of them in the same change. Don't leave them out of sync.

## Layout

| Path | What |
|---|---|
| `db/` | Bank schema (`schema.sql`) and the init script that creates the `aurora`, `vento` and `cerrado` databases |
| `connect/bank-cdc.yaml` | The one CDC pipeline, configured per bank through env vars |
| `schemas/` | Avro value schemas for `pix_ledger` and `med_events` |
| `simulator/med2sim.py` | Plays the Pix settlement layer (SPI): seed, 90-day backfill, live traffic, the scripted scam, the victim's report |
| `app/` | The recovery engine (milestone 3): `med2.trace`, `med2.priority`, `med2.recovery` (DICT side), `med2.psps` (banks' back offices), `med2.api` (FastAPI), `med2.cli`, and `med2.story` (the console's simulator runs, SSE bus and CDC ticker) |
| `ui/` | The web console (milestone 4): React + Vite + TypeScript, an SVG money trail ([ui/src/graph.ts](ui/src/graph.ts)), English and pt-BR text in [ui/src/i18n.tsx](ui/src/i18n.tsx). Add any new UI text to both languages there, and add a translation in `engineText()` when the engine gains a query title or score reason. `npm run build` writes `ui/dist`, which the API serves |
| `scripts/byoc_setup.py` | BYOC setup: Iceberg with Glue, SASL user and ACLs, schemas, topics, Redpanda SQL tables, and a Redpanda SQL service account (role `med2-demo-sql`, organization-wide, so teardown deletes only the demo's own). `--create` makes the cluster; `--teardown` deletes it, its Glue tables and S3 files, its network and the demo resource group |
| `presentation/med2-money-trail.html` | The three.js animation of the whole scam and recovery (nine scenes), in English and pt-BR, dark or light, with presenter notes that pop out or run in a second window. Published as a claude.ai artifact. Keep its numbers in sync with the design |
| `presentation/deck/`, `presentation/deck-pt-br/` | Source files of the Slides decks (English and pt-BR) that introduce Pix and MED 2.0 and link to the animation. The published decks are claude.ai artifacts; the design system's logo and background live only there |
| `presentation/sketches/` | Generator for the decks' hand-drawn intro diagrams (Pix, the scam, MED, MED 1.0, MED 2.0): `gen.mjs` draws the shapes with rough.js, `src/en` and `src/pt` hold the slide templates with the text, and `npm run build` writes the slides into both decks. Edit a template, rebuild, then publish the changed slides |
| `docker-compose.yml`, `Makefile` | Dev stack and entry points; each Makefile target has a `##` comment saying what it does |

## Running things

- `make up`, `make data`, `make scam`, `make report`, `make recover`, `make api`, `make ui`, `make ui-dev`, `make status`, `make topics`.
- To check that the engine still tells the story, run `make scam`, `make report` and `make recover`, and check for 75% / 5%. Then do the same with `ARGS="--reject CER-001982"` and check for 35%.
- With `RP_BROKERS` set in `.env`, everything targets the BYOC cluster, and the local Redpanda and Console (compose profile `local`) stay off. Without it, everything runs locally.
- After switching between local and BYOC, or to a new BYOC cluster, run `make reset` before `make up`. The old replication slots have already sent the existing rows elsewhere. `make up` refuses to start when the target changed, or when shell exports disagree with `.env`, and offers to delete orphan volumes left by an earlier stack ([scripts/preflight-up.sh](scripts/preflight-up.sh)).
- Python runs through `uv` on Python 3.12 (`simulator/` and `app/` are projects; scripts use inline `# /// script` metadata). Don't use the system Python.
- Podman runs the `docker-compose` commands here.
- The UI uses npm (`ui/package-lock.json`), with exact versions in `package.json`. Run `npm run build` in `ui/` to type-check and build. To check the console, run `make ui` and play all seven steps in a browser; it must show the same 75% / 5% and 35%.

## Rules that matter

- **Amounts are integer centavos** (`BIGINT` / `long`) end to end. No floats for money.
- **Redpanda SQL is read-only.** Every action (infraction notifications, blocks, decisions, refunds) writes to the banks' Postgres, and CDC brings it back. Never route around that loop; it's the point of the demo.
- **Balances are derived** from the ledger in SQL, never stored.
- **Both legs of a transfer share the `end_to_end_id`.** It is the topic key and the join key.
- **Topic names carry `TOPIC_PREFIX`** (empty by default; `.env.example` shows `dev_`). SQL tables map to them as `default_redpanda_catalog=><prefix><topic>`. The docs' queries use the unprefixed names. No dots in the prefix: AWS Glue table names can't contain them.
- **Tracing is hop by hop**, one SQL query per hop (§5). Keep it that way even if `WITH RECURSIVE` works, because each query is a visible step on stage.
- **The scripted scam must keep producing the design's numbers:** R$3,750 recovered (75%) against R$250 for MED 1.0, or R$1,750 when Cerrado's NI is rejected. If a change moves these numbers, update the design doc and the mockup too.

## Secrets and safety

- `.env` holds the SASL password and cluster endpoints. It is gitignored; never commit it, print it, or paste its values into docs. `.env.example` documents every key with placeholders.
- The Redpanda license is mounted from `~/.redpanda/redpanda.license`. Don't read or copy it.
- The cluster's S3 bucket `redpanda-cloud-storage-<cluster_id>` also holds tiered storage. Only ever delete under the Iceberg base location.
- The AWS account may hold other workloads. Don't touch Glue databases other than the demo's namespace.

## Docs style

- Expand each acronym the first time it appears in a doc (for example, "PSP (payment service provider)"). Add new terms to the glossary in §12.
- Mark anything taken from docs but not tested on a live cluster as unverified, and record the result once it is tested (§10).
- Prefer official BCB sources. Label anything else as secondary or unofficial in §12.6.

## Git

- Commit and push only when asked. The remote is `origin`, a public GitHub repository (`rafaeltuelho/redpanda-cdc-analytics-pix-med2-simulator`). Since it is public, keep internal details (accounts, prospects, endpoints, IDs) out of commits.
- Commit messages: a short imperative subject, then a body saying what changed and why.
