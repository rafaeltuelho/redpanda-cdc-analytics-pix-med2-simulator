# Pix MED 2.0 funds recovery: demo design (v0.2)

Status: draft for review. Sources: [ideas/03-br-pix-med2.md](../ideas/03-br-pix-med2.md) and the Banco Central do Brasil (BCB) deck [MED_2-0_Circuito_Pix-Dia_1.pdf](../ideas/MED_2-0_Circuito_Pix-Dia_1.pdf) (Circuito Pix, 14 Oct 2025). User interface (UI) mockup: [pix-med2-ui-mockup.html](pix-med2-ui-mockup.html). Acronyms and terms: [§12 Glossary](#12-glossary).

## 1. The pitch

In 2025, MED (*Mecanismo Especial de Devolução*, the Pix Special Return Mechanism) recovered on average **9.3% of the contested amount** (BCB). The reason: MED 1.0 could only block and return funds at the **first** receiving account, and scam money is spread across mule accounts within minutes. MED 2.0 traces the money beyond the first account.

The demo: a victim at **Banco Aurora** sends R$5,000 to a fake seller. Within minutes it spreads across mule accounts at **Fintech Vento**, **Banco Cerrado** and back into Aurora. Aurora opens a funds recovery. The console traces the money hop by hop across the three institutions, ranks which transfers to block using 90 days of history, sends infraction notifications to each bank, and processes refunds in sequence.

The punchline on screen: **MED 1.0 would have recovered R$250 (5%). MED 2.0 recovers R$3,750 (75%).**

| Redpanda piece | Job in the story | What the audience sees |
|---|---|---|
| Redpanda Connect `postgres_cdc` | Turns three banks' ledgers into one normalized, enriched stream without touching the ledger apps | Transfers, blocks and refunds appear seconds after they hit each bank's Postgres |
| Iceberg-enabled topics | Keeps 90 days of Pix history and past MED cases in open Parquet tables, past topic retention | "This account was marked in a MED case 3 weeks ago": data no longer in the topic drives the prioritization |
| Redpanda SQL | One Postgres-wire query over live + history, run once per hop | A query inspector showing each statement, its latency and rows as the graph grows |

## 2. How MED 2.0 actually works (from the BCB deck)

The payer's PSP (payment service provider, from *prestador de serviços de pagamento*: the bank or fintech that holds the account) opens a **Funds Recovery** (Recuperação de Valores) in the DICT (*Diretório de Identificadores de Contas Transacionais*, BCB's directory of Pix keys and accounts, which also runs MED) on the **root transaction**. Then:

| # | Stage | What happens | Our demo |
|---|---|---|---|
| 1 | Instauração | Payer PSP opens the recovery on the root transaction | Victim reports in Aurora; row in Aurora's `funds_recoveries` |
| 2 | Rastreio (trace) | DICT, with GRAF (the BCB tracing component; the decks don't publish what the acronym stands for), traces transactions from the root using parameters **MinTransactionAmount**, **MaxTransactions**, **HopWindow** (time between money in and money out of an account), **MaxHops** | Trace engine runs one Redpanda SQL query per hop with the same four parameters |
| 3 | Priorização | An algorithm picks which traced transactions get an infraction notification (NI). Not all do. | Our scoring uses Iceberg history (account age, inbound pattern, prior MED marks) |
| 4 | Bloqueio | NIs go to the receiving PSPs, which block the balance. NIs leaving a node are capped at the amount requested for blocking at that node. | Rows in each bank's `infraction_reports`; the bank blocks `min(balance, amount)`; CDC (change data capture) brings it back |
| 5 | Análise | Receiving PSPs accept or reject each NI within **up to 7 days** | Each bank "analyst" accepts (presenter can reject one) |
| 6 | Consequences | Every accepted NI marks the receiver as a fraudster in DICT, but **only branches connected to the root** can be refunded | Rejecting one NI disconnects everything downstream of it |
| 7 | Devolução | Payer PSP has up to **72 h** to start refunds once a continuous path of accepted NIs exists. DICT sends refund requests **sequentially**: first to the root's receiver, then in priority order, each capped at the amount still owed. | Refund ledger entries at each bank (debit the mule, credit the victim), arriving via CDC; recovered counter climbs |
| 8 | Conclusão | DICT tells the payer PSP the recovery is closed | Summary card |

The deck describes two modes. **AUTOMATED:** DICT traces, prioritizes and sends NIs in one step. **INTERACTIVE:** the payer PSP can request several traces with different parameters and use its **own prioritization algorithm** before NIs go out. The demo runs INTERACTIVE: the presenter changes parameters and re-runs the trace live, which shows off ad hoc SQL over live + historical data.

Two points that are easy to get wrong: the 7 days is the receiving PSPs' analysis window, not a deadline to complete returns; refunds from mules after the root are new Pix payments from the mule's PSP to the victim (an ISO 20022 pacs.008 message, from the *payments clearing and settlement* message family), not reversals.

## 3. Scope decisions (to keep it simple)

1. **Framing: we play DICT/GRAF.** Redpanda SQL is the tracing layer the Central Bank coordinates across institutions. We say this out loud. A "one bank's view" variant comes later.
2. **Three institutions, one Postgres instance, three databases** (`aurora`, `vento`, `cerrado`), same schema. Each database gets its own CDC pipeline: one template, three deployments.
3. **Two shared topics.** Each pipeline normalizes into `pix_ledger` and `med_events` and stamps the institution's ISPB (*Identificador do Sistema de Pagamentos Brasileiro*, the 8-digit institution code). No `UNION` views in SQL, and it fits the coordinator framing.
4. **Amounts as integer centavos** (`BIGINT`) end to end.
5. **Balances are derived** in SQL from the ledger. No balance UPDATE stream.
6. **Redpanda SQL is read-only, so all actions write to the banks' Postgres** (NIs, blocks, decisions, refunds). CDC carries them back. This closes the loop and is the strongest CDC moment.

## 4. Architecture

```
  ┌──────────────────────────── Demo app (one container) ────────────────────────────┐
  │  Simulator          Recovery engine (plays DICT)                    Web UI        │
  │  (plays SPI)        trace → prioritize → NI → analysis → refunds    (React)       │
  └────┬────────────────────────┬───────────────────────┬─────────────────▲──────────┘
       │ INSERT debit + credit   │ SELECT (pg wire)      │ INSERT NI,       │ SSE
       ▼ same end_to_end_id      │                       ▼ refunds          │
  ┌──────────┐ ┌──────────┐ ┌──────────┐                                    │
  │ aurora   │ │ vento    │ │ cerrado  │   Postgres (logical replication)   │
  └────┬─────┘ └────┬─────┘ └────┬─────┘                                    │
       │ postgres_cdc│            │        Redpanda Connect: 3 pipelines     │
       ▼            ▼            ▼                                          │
   flatten → enrich (institution, account age, KYC tier) → route → Avro (Schema Registry)
       └──────┬─────┴────────────┘                                          │
              ▼                                                             │
   topics: pix_ledger, med_events (Iceberg-enabled, short retention)        │
              │                └──► Iceberg tables in S3 (REST catalog: AWS Glue)
              ▼                                                             │
          Redpanda SQL ── live topic + Iceberg history in one SELECT ───────┘
```

### 4.1 Source schema (each bank's Postgres)

```sql
CREATE TABLE accounts (
  account_id   TEXT PRIMARY KEY,         -- 'VEN-000417'
  holder_name  TEXT NOT NULL,            -- synthetic
  doc_masked   TEXT NOT NULL,            -- '***.417.***-**'
  kyc_tier     SMALLINT NOT NULL,        -- 1 basic, 2 full, 3 business
  opened_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE ledger_entries (
  entry_id          BIGSERIAL PRIMARY KEY,
  end_to_end_id     TEXT NOT NULL,       -- Pix E2E ID, same on both legs
  account_id        TEXT NOT NULL REFERENCES accounts,
  direction         TEXT NOT NULL CHECK (direction IN ('DEBIT','CREDIT')),
  amount_cents      BIGINT NOT NULL,
  counterparty_ispb TEXT NOT NULL,
  counterparty_acct TEXT NOT NULL,
  entry_type        TEXT NOT NULL,       -- PIX, CASH_OUT, MED_REFUND
  recovery_id       TEXT,                -- set on MED_REFUND entries
  occurred_at       TIMESTAMPTZ NOT NULL -- event time; backfill writes past values
);

CREATE TABLE funds_recoveries (           -- opened by the payer's PSP
  recovery_id     TEXT PRIMARY KEY,
  root_e2e_id     TEXT NOT NULL,
  victim_account  TEXT NOT NULL REFERENCES accounts,
  contested_cents BIGINT NOT NULL,
  reason          TEXT NOT NULL,         -- FAKE_SELLER, FAKE_SUPPORT, TAMPERED_QR
  status          TEXT NOT NULL,         -- OPEN, TRACED, BLOCKING, ANALYSIS, REFUNDING, CLOSED
  recovered_cents BIGINT NOT NULL DEFAULT 0,
  updated_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE infraction_reports (         -- received by the receiving PSP
  ni_id                   TEXT PRIMARY KEY,
  recovery_id             TEXT NOT NULL,
  end_to_end_id           TEXT NOT NULL, -- the traced transaction
  account_id              TEXT NOT NULL REFERENCES accounts,
  priority                INT  NOT NULL,
  infraction_amount_cents BIGINT NOT NULL, -- requested block (InfractionAmount)
  blocked_cents           BIGINT NOT NULL DEFAULT 0,
  status                  TEXT NOT NULL, -- RECEIVED, BLOCKED, AGREED, DISAGREED, CLOSED
  updated_at              TIMESTAMPTZ NOT NULL
);
```

`funds_recoveries` and `infraction_reports` are updated in place, so CDC emits UPDATEs too: every status change in the case is an event.

### 4.2 Connect pipeline (one template, three deployments)

Sketch, not final config:

```yaml
input:
  postgres_cdc:
    dsn: ${PG_DSN}
    schema: public
    tables: [ ledger_entries, funds_recoveries, infraction_reports ]
    slot_name: med_${BANK_CODE}
    stream_snapshot: true

pipeline:
  processors:
    - mapping: |                           # flatten, stamp institution
        root = this
        root.ispb = env("BANK_ISPB")
        root.institution = env("BANK_NAME")
        root.cdc_op = @operation
        root.source_table = @table
    - branch:                              # enrich ledger rows with account metadata
        request_map: 'root = if @table == "ledger_entries" { this.account_id } else { deleted() }'
        processors:
          - cached:
              cache: accounts_cache
              key: '${! content() }'
              processors:
                - sql_select:
                    driver: postgres
                    dsn: ${PG_DSN}
                    table: accounts
                    columns: [ kyc_tier, opened_at ]
                    where: account_id = ?
                    args_mapping: 'root = [ content().string() ]'
        result_map: |
          root.kyc_tier = this.index(0).kyc_tier
          root.account_opened_at = this.index(0).opened_at
    - switch:                              # route + encode per target topic
        - check: '@table == "ledger_entries"'
          processors: [ { schema_registry_encode: { subject: pix_ledger-value } } ]
        - processors:  [ { schema_registry_encode: { subject: med_events-value } } ]

output:
  redpanda:
    topic: '${! if @table == "ledger_entries" { "pix_ledger" } else { "med_events" } }'
    key: '${! this.end_to_end_id.or(this.recovery_id) }'
```

What this shows in Connect: CDC, Bloblang normalization, lookup enrichment with a cache, routing by source table, Schema Registry encoding.

### 4.3 Topics and Iceberg

| Topic | Key | Iceberg | Retention | Why |
|---|---|---|---|---|
| `pix_ledger` | `end_to_end_id` (both legs in one partition) | on | 1 h (`RETENTION_MS`) | The 90-day history lives only in Iceberg, so "history" in every query is genuinely Iceberg |
| `med_events` | `recovery_id` | on | short | Recoveries and NIs; past fraud marks feed prioritization; audit trail |

Iceberg partitioned by day of `occurred_at` / `updated_at`, with a 60 s target lag (`ICEBERG_LAG_MS`). REST (representational state transfer) catalog: AWS (Amazon Web Services) Glue (Redpanda SQL doesn't work with the `object_storage` catalog type). [scripts/byoc_setup.py](../scripts/byoc_setup.py) sets all of this up; see the [README](../README.md#moving-to-byoc-milestone-2).

## 5. The hard part: tracing without recursion

**Tested on the live cluster (Redpanda SQL 1.5.3, BYOC, 25 Nov 2026):** `WITH RECURSIVE` is not supported. A minimal recursive CTE (common table expression) fails with `syntax error at or near "n"`, while a plain `WITH` works. This matches the docs: the [WITH clause reference](https://docs.redpanda.com/cloud-data-platform/reference/sql/sql-clauses/with/) says Redpanda SQL "only supports non-materialized CTEs" (each `WITH` is inlined into the query) and its syntax has no `RECURSIVE` keyword; the [CREATE VIEW limitations](https://docs.redpanda.com/cloud-data-platform/reference/sql/sql-statements/create-view/#limitations) rule out recursive views. So "follow the money until it stops" can't be one statement.

**Approach: the recovery engine runs one query per hop, breadth-first** ([app/med2/trace.py](../app/med2/trace.py)). Each round takes the frontier of tainted accounts and asks Redpanda SQL where their money went within `HopWindow`. This is also the best visual: every hop is a query in the inspector and the graph grows one ring at a time.

```sql
-- Trace round N: outgoing transfers from frontier accounts, matched to the credit leg
SELECT d.end_to_end_id,
       d.ispb AS from_ispb, d.account_id AS from_acct,
       c.ispb AS to_ispb,   c.account_id AS to_acct,
       d.amount_cents, d.entry_type,
       d.occurred_at AS debited_at, c.occurred_at AS credited_at,
       c.kyc_tier AS to_kyc_tier, c.account_opened_at AS to_opened_at
FROM default_redpanda_catalog=>pix_ledger d
LEFT JOIN default_redpanda_catalog=>pix_ledger c
       ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
WHERE d.direction = 'DEBIT'
  AND d.ispb || ':' || d.account_id IN ('22222222:VEN-000417')      -- frontier
  AND d.occurred_at >= TIMESTAMP '2026-11-24 14:02:10'              -- taint arrived
  AND d.occurred_at <  TIMESTAMP '2026-11-24 14:02:10' + INTERVAL '6 hours'  -- HopWindow
  AND d.amount_cents >= 5000                                        -- MinTransactionAmount
ORDER BY d.occurred_at;
```

```sql
-- Prioritization input, per receiving account: 90-day history (mostly from Iceberg)
SELECT COUNT(*)                          AS inbound_90d,
       COUNT(DISTINCT counterparty_acct) AS distinct_senders_90d,
       MIN(occurred_at)                  AS first_seen
FROM default_redpanda_catalog=>pix_ledger
WHERE ispb = '33333333' AND account_id = 'CER-001982'
  AND direction = 'CREDIT' AND occurred_at >= NOW() - INTERVAL '90 days';

-- Prior fraud marks: accepted NIs against this account in earlier recoveries
SELECT COUNT(*) AS prior_marks
FROM default_redpanda_catalog=>med_events
WHERE source_table = 'infraction_reports' AND status = 'AGREED'
  AND ispb = '33333333' AND account_id = 'CER-001982'
  AND recovery_id <> 'REC-2026-11-0042';
```

```sql
-- Balance available to block (derived)
SELECT SUM(CASE WHEN direction = 'CREDIT' THEN amount_cents ELSE -amount_cents END) AS balance_cents
FROM default_redpanda_catalog=>pix_ledger
WHERE ispb = '33333333' AND account_id = 'CER-001982';
```

**Contrast slide:** the same trace as a fixed-depth self-join (`MaxHops` `LEFT JOIN`s on `pix_ledger`). One statement, but depth is hard-coded and splits multiply rows. The iterative version is the honest answer.

### 5.1 Rules (explainable on one slide)

- **Trace parameters** (official names, editable in the UI): `MinTransactionAmount` R$50, `MaxTransactions` 20, `HopWindow` 6 h, `MaxHops` 5.
- **Taint allocation, FIFO (first in, first out).** A tainted credit of R$X taints the account's next outgoing debits, oldest first, until R$X is used up.
- **Prioritization score** (our own algorithm, allowed in INTERACTIVE mode; [app/med2/priority.py](../app/med2/priority.py)): tainted amount × receiver risk. Risk starts at 0.1 and is clamped to 0–1:

  | Signal (from 90 days of history and earlier MED cases) | Risk |
  |---|---|
  | Account under 30 days old / under 90 days old | +0.5 / +0.15 |
  | KYC (know your customer) tier 1 | +0.25 |
  | Accepted NI against it in an earlier recovery (prior MED mark) | +0.3 |
  | 10 or more distinct senders in 90 days on an account under 60 days old | +0.2 |
  | Business account (KYC tier 3) at least 2 years old | −0.5 |

  An account gets an NI if its risk is at least 0.3. The root's receiver always gets one, and always comes first; the others follow by score.
- **NI cap per node:** NIs leaving a node never ask to block more than was requested at that node (BCB rule).
- **Stop conditions:** no outgoing debits in `HopWindow` (money at rest), `CASH_OUT` (money gone), below `MinTransactionAmount`, `MaxHops`, or `MaxTransactions`.
- **In flight:** a debit with no credit leg yet is a dashed edge, re-checked next round.

### 5.2 The scripted scam (deterministic seed)

| Account | Institution | What happens | Signal from history |
|---|---|---|---|
| Victim `AUR-118204` | Aurora | Pays R$5,000 to a "seller" (root transaction) | |
| Mule M1 `VEN-000417` | Vento | Had R$200. Sends R$3,000 to M2, R$1,500 to M3, R$450 to a shop. R$250 left. | Account 12 days old |
| M2 `CER-001982` | Cerrado | Sends R$2,500 to M4. R$500 left. | Marked in a MED case 3 weeks ago (Iceberg) |
| M3 `VEN-003391` | Vento | Holds R$1,500 | Account 9 days old, 31 inbound from 27 senders |
| M4 `AUR-120577` | Aurora | Cash-out R$1,000. R$1,500 left. | KYC tier 1 |
| Shop `CER-000088` | Cerrado | Receives R$450 | Business account, 6 years, steady history: **not prioritized** |

Result: blocked R$250 + R$500 + R$1,500 + R$1,500 = **R$3,750 recovered**. Lost: R$1,000 cash-out, R$450 at the shop (deprioritized). MED 1.0 would have stopped at M1: R$250.

Refund order: M1 first (root receiver), then by priority, each capped at what's still owed.

The engine reproduces these numbers on the BYOC cluster (milestone 3): R$3,750 recovered (75%) against R$250 for MED 1.0, and R$1,750 (35%) when Cerrado rejects M2's NI. `make scam` first resets the mules to these starting balances (M1 R$200, the others R$0), and Ana to the mockup's R$12,480 with a transfer from her employer, because an earlier run's payment, refunds and blocks move money. Repeated runs also find the earlier runs' NIs as prior MED marks, which raises the risk of M1, M3 and M4 and can change the NI order, but not the amounts.

### 5.3 The bumps, each with a demo moment

| Bump | Demo moment |
|---|---|
| Timing: debit visible, credit not yet | Dashed in-flight edge that turns solid next round |
| Partial chain: a bank's pipeline is down | Presenter stops Cerrado's pipeline; the trace stalls at the Cerrado boundary; restart, CDC resumes from the replication slot, the trace completes with nothing lost |
| Splitting | FIFO allocation on the edges ("R$3,000 of R$5,000 tainted") |
| Prioritization | The R$450 shop edge is traced but greyed out, with the history reason |
| Rejected NI (connected-branch rule) | Presenter rejects M2's NI: M2 and M4 keep their fraud marks but M4's branch is disconnected, so recovery drops from R$3,750 to R$1,750 |
| Depth | Stop reason on each leaf: at rest, cash-out, below minimum, max hops |

## 6. The web UI

Dark operations-console look, presenter-friendly, two tabs. See the mockup (keys: → / ← steps, `F` flow drawer, `Q` SQL drawer, `A` architecture tab).

**Recovery tab** (the story)
- **Header:** recovery ID, stage tracker (Instauração → Conclusão), Recovery / Architecture tabs, Flow and SQL drawer toggles, step controls. The SQL drawer opens by itself on the engine's first query of each run. While it is open, the money trail keeps its size and scrolls sideways (mouse wheel or trackpad) to show the part under the drawer.
- **Money trail (the hero):** three swimlanes, one per institution. Accounts as nodes, transfers as edges. The scripted mules carry their M1–M4 labels from §5.2. Red = tainted, dashed = in flight, dotted grey = not prioritized, cyan = blocked (confirmed via CDC), green = refunded. History badges on nodes. A "last query" chip (title and latency) keeps SQL visible when the drawer is closed; click it to open the drawer.
- **Participants column (left):** hidden when the console opens, so the money trail has the room; the **App** button or `B` shows it. It switches automatically with the story, or by hand.
  - *Victim · Aurora app:* phone screen. Home → Pix sent → report the scam → recovery tracker (blocked so far) → incoming MED refunds. On the home screen the scammer's sponsored post sits in her feed; in the live console its **Buy with Pix** button runs the scam, and the app's **Report a scam (MED)** button opens the recovery once the scam has played.
  - *Bank analysts:* MED back-office for each bank, with its NI inbox (RECEIVED → BLOCKED → AGREED / DISAGREED → REFUNDED). During Análise, Cerrado's NI has a "Reject instead" button that re-runs the step and shows the connected-branch rule.
- **Drawers (toggle):** left = compact data flow with live particles; right = Redpanda SQL query inspector with the trace parameters and every statement, latency, rows and live/Iceberg source. Each statement has a copy button, with its parameters filled in, so the presenter can run it in psql.
- **Language:** the console speaks English or Brazilian Portuguese (pt-BR), switched with **EN / PT** in the header or `?lang=pt-BR` in the URL. In English the MED stages get English names (Opening, Tracing, Prioritization, Blocking, Analysis, Refund, Closing), with the BCB's Portuguese name on hover. Data values stay the same in both (table names, statuses in the CDC ticker, account IDs, the DICT trace parameter names). The engine's query titles and score reasons are English; the console translates them on screen, so the CLI's output doesn't change.
- **Bottom:** CDC event ticker (hidden until the presenter toggles it with the **CDC** button or `C`), scoreboard (recovery ID and status, contested, blocked, recovered, MED 1.0 marker, analysis and refund timers).

**Architecture tab** (the platform explanation)
- Full-screen live diagram: three bank Postgres → three Connect pipelines (cdc → enrich → route) → `pix_ledger` / `med_events` → Iceberg (Amazon S3, Simple Storage Service; AWS Glue) and Redpanda SQL → console, with the write-back path (NIs, blocks, refunds) drawn back to the banks.
- Same events as the Recovery tab, so the presenter can switch mid-story and the particles match.
- Two shaded areas show who runs what: the bank Postgres and Connect pipelines sit in **each bank's infrastructure**, and the topics, Iceberg tables and Redpanda SQL in **BCB · DICT / SPI**, the shared layer the Central Bank runs.
- Component cards on the right highlight in sync with the active stage. They're hidden until the presenter toggles them with the **Components** button (in place of **Flow** on this tab) or `P`; CDC ticker below when it's toggled on.

**Story steps for the presenter**
1. A normal day: background Pix traffic, 90 days in Iceberg.
2. The scam: chain plays out in about 30 s.
3. Instauração: victim reports; recovery appears via CDC.
4. Rastreio: hop-by-hop trace, inspector fills.
5. Priorização + Bloqueio: scores from history; NIs written to banks; locks appear as CDC confirms.
6. Análise: banks accept (optional reject).
7. Devolução + Conclusão: sequential refunds land in Aurora's ledger; scoreboard shows 75% vs 5%.

**Stack:** Python FastAPI (simulator, recovery engine, SSE, server-sent events, to the browser; `psycopg` for both Postgres and Redpanda SQL) plus React + Vite ([ui/](../ui/)). The money trail is a hand-drawn SVG (scalable vector graphics) with one swimlane per institution and one column per hop, not React Flow: the fixed swimlane layout from the mockup is simpler to draw directly. One process: the API serves the built UI. The ticker and counters also read from Redpanda SQL, so the whole UI reads through one SQL interface: the ticker polls both topics by Kafka record timestamp, and the victim's balance is derived from `pix_ledger`.

**Live console vs mockup (milestone 4):** every step calls the engine for real, so the console only moves forward; **New run** starts a new scam instead of stepping back. In Análise the presenter marks each NI agree or reject, then sends all decisions at once (the mockup's "Reject instead" re-ran the step). The query inspector labels each statement with the tables it reads (each spans the live topic and Iceberg), not the mockup's per-source row counts, which Redpanda SQL doesn't report (§10.2). Topic retention shows the configured value (1 h), where the mockup said 6 h.

## 7. Data

- **Synthetic, calibrated** with BCB's monthly MED statistics (Olinda, BCB's OData API; OData is the Open Data Protocol) for fraud rate and average contested amount, scaled down.
- **Backfill:** 90 days of background traffic (about 200k transfers) with backdated `occurred_at`, through the normal CDC path, plus a few earlier recoveries so prior fraud marks exist in `med_events`.
- **Live:** 5 to 20 transfers per second of noise, plus the scripted scam on demand.
- **Deterministic seed** so the scam and planted history are identical every run.

## 8. Deployment

Two profiles, same pipeline YAML (YAML Ain't Markup Language) config and app code. Only env vars change.

| Piece | Dev (laptop) | Demo (cloud) |
|---|---|---|
| Redpanda cluster + SQL | Local single-node Redpanda container (no Iceberg, no SQL) for milestone 1; BYOC (Bring Your Own Cloud) on AWS from milestone 2, shared by both profiles | BYOC on AWS |
| Iceberg catalog | none locally; AWS Glue REST once on BYOC | AWS Glue REST |
| Postgres | Docker Compose, one container, three databases, `wal_level=logical` | Amazon RDS (Relational Database Service), one instance, three databases, `rds.logical_replication = 1`, reachable from the BYOC VPC (virtual private cloud) |
| Connect pipelines | 3 `redpandadata/connect` containers in Docker Compose, same YAML (needs an enterprise license file locally for `postgres_cdc`) | Redpanda Cloud managed pipelines × 3, secrets in the Cloud secret store |
| Demo app | Docker Compose next to Postgres | Laptop pointing at RDS, or a small Amazon ECS (Elastic Container Service) service |

Rules that keep the move painless:
- All connection details come from env vars (`PG_DSN`, `BANK_CODE`, `BANK_ISPB`, `BANK_NAME`, broker and Schema Registry settings). No profile-specific YAML.
- Separate replication slot names per profile (`med_dev_aurora` vs `med_aurora`) so a forgotten local pipeline never holds a slot on RDS.
- Separate topic prefix for dev if both profiles share the cluster (`dev.pix_ledger`), mapped to separate SQL tables.
- `make dev-up` / `make demo-deploy` as the two entry points.

## 9. Build plan

| Milestone | Outcome | Learn / write up |
|---|---|---|
| Milestone 1: Source + CDC (done) | Three databases, simulator, three pipelines into `pix_ledger` and `med_events`; see [README](../README.md) | CDC envelope, slots, enrichment cache |
| Milestone 2: Iceberg + SQL (done) | Iceberg on with AWS Glue, 90-day backfill, tables mapped, trace queries checked on BYOC ([scripts/byoc_setup.py](../scripts/byoc_setup.py)); results in §10 | Iceberg lag, schema mapping, live + history in one query |
| Milestone 3: Recovery engine (done) | Trace, prioritize, NI, analysis, refunds as a command (`make recover`) and an HTTP API (application programming interface) ([app/](../app/)) | The recursion bump, allocation and connected-branch rules |
| Milestone 4: Web UI (done) | The console with the seven steps, live against BYOC (`make ui`); see the [README](../README.md#milestone-4-the-web-console) | SSE from the engine, CDC ticker through Redpanda SQL |
| Milestone 5: Bumps on stage | Pipeline stop/restart, in-flight edges, NI rejection | Partial chains and recovery |

## 10. Open questions to verify early (milestone 2)

Results are from the BYOC cluster on 25 Nov 2026 (Redpanda 26.2.7, Redpanda SQL 1.5.3), with about 244,000 ledger rows.

1. **`WITH RECURSIVE`: not supported.** `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT i FROM n` fails with `syntax error at or near "n"`; a plain `WITH` works. The engine stays hop by hop (§5).
2. **Live vs Iceberg rows: no source column, but offsets tell part of it (checked 27 Nov 2026).** Every row has a `redpanda` column with `partition`, `offset`, `timestamp`, `key`, `headers` and `timestamp_type`, but nothing that says where the row was read from. `EXPLAIN` only lists the `explain()` helper modes (`physical_plan`, `timing`, `config`). What works: a row whose offset is below its partition's log-start offset (from `rpk topic describe -p`) can only come from Iceberg. Right after a scam, one query returned 244,037 such rows plus the scam's 13 rows still in the topic (5, 2 and 6 per partition). Each partition's Iceberg count equaled its log-start offset (81,557, 80,865 and 81,615). Offset is a reserved word, so write `(redpanda)."offset"`. Rows at or above log start can be read from either source: a row stays in the topic after Iceberg has it, and the catalog uses the HTTP Proxy's translation state to avoid overlap. So the UI badge says "Iceberg" for rows below log start and "live" for the rest, or labels by record age against the 1 h retention.
3. **Self-join latency: about 400 ms** per trace hop (the `pix_ledger` debit-to-credit join), about 2.6 s for the whole 3-hop trace including the root lookup. The history and prior-marks queries take about 400 ms each.
4. **Retention vs Iceberg translation: nothing is lost (checked 27 Nov 2026).** Two days after the backfill, with all of it past the 1 h retention, `COUNT(*)` on `dev_pix_ledger` returned every row (244,037), with no gaps and no duplicates across the topic/Iceberg boundary. A second cluster also showed that retention waits for translation (28 Nov 2026). Its Iceberg base location pointed at a bucket that no longer existed, so nothing could be written to Iceberg for 5½ hours. Every partition's log-start offset stayed at 0, so the topic deleted nothing. Once the base location was fixed, Redpanda wrote the whole backlog (245,761 rows, 91 daily partitions) to Iceberg within a minute.
5. **Iceberg commit lag:** the cluster default is 60 s (`iceberg_target_lag_ms`), and the topics set it explicitly. After the backfill, S3 had 292 Parquet files under `iceberg/med2/`, one per topic partition per day.
6. **Frontier filter:** string-concat `IN (...)`, multi-column `(ispb, account_id) IN (...)` and `OR` lists all work, at the same latency. The engine uses an `OR` list because each frontier account has its own `HopWindow`. Bound parameters (`%s`, `= ANY(%s)`) work too. A hand-written hop 1 that takes the window from a plain `WITH` (the root's credit time) and adds `INTERVAL '6 hours'` in the join condition also works, and returns the same rows as the engine's statement (30 Nov 2026). The chained `WITH` versions of hops 2 and 3 in the walkthrough's showcase haven't been run yet.
7. **Pipeline control from the UI: open** (milestone 5).
8. **Redpanda SQL login with a service account: works (checked 2 Dec 2026).** `POST /v1/service-accounts` with an inline role binding (role with `dataplane_sql_manage` and `dataplane_sql_access`, scope `SCOPE_RESOURCE_TYPE_CLUSTER` on the demo's cluster) returns the client ID and secret once. `auth_method=client_secret` then logs in as `<id>@iam.serviceaccount.redpanda.com` and reads `pix_ledger`. The first login failed with `authentication failed` for about 15 s, until Redpanda Cloud provisioned the SQL user. The `rpk cloud auth token` login it replaces expires after a few hours, which stopped one rehearsal mid-recovery.

## 11. Later variants

- **One bank's view:** only Vento's data in SQL, with incoming NIs as events.
- **AUTOMATED mode:** one click runs trace, prioritization and NIs in a single step.
- **Continuous monitoring in Connect:** a Connect pipeline with a taint cache could flag new inbound funds to a blocked or marked account as they arrive. The Guia MED says a receiving PSP must block new credits during the analysis period, up to the requested amount, so this has a regulatory hook. (BCB is retiring the `MonitorAccount` field; DICT now always sends `false`.)
- **Open format proof:** query the same Iceberg tables from DuckDB or Athena as the regulator's audit. The demo walkthrough's Step 1 detour already has an Athena query over `pix_ledger` in Glue.
- **Kafka Streams (optional, v2):** a small Streams app that keeps per-account velocity features (inbound count, distinct senders, money-in to money-out time) in a state store and writes `mule_signals` to an Iceberg-enabled topic. Proves Kafka API compatibility and adds real-time mule scoring before a case is opened. Kept out of v1 because it adds a JVM (Java virtual machine) service and a fourth technology to explain.

## 12. Glossary

Portuguese terms keep their original spelling; the English gloss comes after. Definitions follow the BCB *Guia de implementação dos procedimentos de devolução no Pix* (Guia MED, v4.3, "Termos e Siglas") and the MED 2.0 Circuito Pix decks unless another source is cited.

### 12.1 Key MED 2.0 dates and deadlines

| What | Value | Source |
|---|---|---|
| MED (1.0) in force | since November 2021 | Voto 7/2026–BCB |
| MED 2.0 rules published | 28 Aug 2025 (Resolução BCB nº 493) | Circuito Pix Dia 1 |
| Optional adoption | from 23 Nov 2025 | Voto 7/2026–BCB |
| Mandatory adoption | from 2 Feb 2026, with no penalty proceedings for non-implementation until 10 May 2026 | Voto 7/2026–BCB |
| Age limit of the root transaction | at most 80 days (30 days if the root is itself a refund) | Guia MED |
| Analysis of each NI by the receiving PSP | up to 7 calendar days from when the NI is opened | Guia MED |
| Payer PSP starts refunds | up to 72 h after analysis ends (not counted in the 7 days); otherwise DICT closes the recovery and blocks are released | Guia MED |
| Each receiving PSP executes its refund | 6 h (in 99% of cases), requests sent one at a time, so 4 PSPs can take up to 24 h | Guia MED, Manual de Tempos do Pix |
| Precautionary block (bloqueio cautelar) | up to 72 h, at the receiving PSP's initiative | Guia MED |

The 7 days is the analysis window; the refund stage follows it.

### 12.2 Pix and MED terms

| Term | Expansion / original | Meaning |
|---|---|---|
| **BCB** (also Bacen, BC) | Banco Central do Brasil | Brazil's central bank. Owns and runs Pix, the SPI and the DICT. |
| **Pix** | (brand name, not an acronym) | Brazil's instant payment scheme (*arranjo de pagamentos*), run by BCB. Settles 24×7 in real time; a payment is final and, as a rule, irreversible. |
| **SPI** | Sistema de Pagamentos Instantâneos | BCB's real-time gross settlement system that settles Pix payments between institutions, in reais, around the clock. |
| **RSFN** | Rede do Sistema Financeiro Nacional | Private network linking BCB and the institutions of the Brazilian payment system. Pix messages to and from the SPI travel over it, not the public internet (endpoints end in `.rsfn.net.br`). |
| **Conta PI** | Conta Pagamentos Instantâneos (Instant Payments Account) | Each direct SPI participant's settlement account at BCB, funded with the institution's own money. SPI settles every Pix between two Conta PI accounts; customer balances stay in each bank's ledger. Not one account per person. |
| **STR** | Sistema de Transferência de Reservas | BCB's large-value transfer system. Institutions use it to move money between their reserves account and their Conta PI. |
| **ICOM** | Interface de Comunicação | The SPI's HTTPS interface on the RSFN through which participants send and receive ISO 20022 messages (pacs.008, pacs.004, TRCK.002…). Documented in BCB's *Manual das Interfaces de Comunicação*. |
| **DICT** | Diretório de Identificadores de Contas Transacionais | BCB's directory of Pix keys and transactional accounts. Also hosts MED: infraction notifications, fraud marks, refund requests and, in MED 2.0, funds recoveries and tracking graphs. |
| **PSP** | Prestador de Serviços de Pagamento | Payment service provider: any Pix participant that holds accounts (bank, fintech, payment institution). |
| **PSP do pagador / PSP do recebedor** | payer's PSP / payee's PSP | The sender's institution and the receiver's institution in a given Pix. |
| **PSP recuperador** | recovering PSP | The participant that opens a Funds Recovery in DICT, usually the victim's PSP. |
| **ISPB** | Identificador do Sistema de Pagamentos Brasileiro | 8-digit code that identifies each institution in the Brazilian payment system. The demo uses fake ones (`11111111`, …). |
| **Chave Pix** | Pix key | Alias (phone, email, CPF/CNPJ or random key) registered in DICT that points to an account. |
| **E2E ID / EndToEndId** | end-to-end identifier | Unique ID of a Pix payment, generated by the payer's PSP from its ISPB, the date and time and a unique suffix (format in the Manual de Padrões para Iniciação do Pix). Both ledger legs carry it, which is what joins them in the demo. |
| **MED** | Mecanismo Especial de Devolução | Special Return Mechanism: rules and procedures for returning a Pix when there is well-founded suspicion of fraud, or an operational failure by a participant. |
| **MED 2.0** | — | The MED revision from Resolução BCB nº 493/2025. Traces funds beyond the first receiving account, blocks them along the path and refunds them in sequence. |
| **Recuperação de Valores (RV)** | Funds Recovery (`FundsRecovery` in the DICT API) | The MED 2.0 process for fraud and scams: tracing, blocking and refunding not only at the destination of the original transaction but also in subsequent ones. Replaces opening an infraction notification directly. |
| **Transação raiz** | root transaction | The original Pix the victim contests; tracing starts from it. |
| **Grafo de Rastreamento** | tracking graph | The graph of transactions the DICT builds from the root transaction (API: `POST /funds-recoveries/{id}/tracking-graph`). |
| **GRAF** | (expansion not found in public sources) | The BCB component that, per the Circuito Pix deck, supports DICT in tracing from the root transaction. The decks don't spell out the name. |
| **Rastreio / Priorização** | tracing / prioritization | MED 2.0 steps: build the graph, then pick which transactions receive an NI. In the INTERACTIVE flow the PSP may apply its own prioritization. |
| **Fluxo Automatizado / Interativo** | AUTOMATED / INTERACTIVE flow | Two ways to run a recovery. AUTOMATED: DICT traces, prioritizes and sends NIs in one step. INTERACTIVE: the PSP requests traces (possibly several, with different parameters) and prioritizes before NIs go out. |
| **NI — Notificação de Infração** | infraction notification (`infraction-reports`) | A notification opened in DICT against a receiving user when there is well-founded suspicion of fraud. The receiving PSP analyses it; if it agrees, a fraud mark is recorded and a refund request becomes possible. |
| **Marcação de fraude** | fraud mark | A record in DICT linked to the user (and, where relevant, the Pix key), created when the receiving PSP confirms an NI or when a PSP finds fraud by its own customer. Visible to all Pix participants. |
| **Bloqueio cautelar** | precautionary block | A block of up to 72 h that the receiving PSP can apply on suspicion of fraud while it looks into the case. |
| **Solicitação de devolução** | refund request (`refunds`) | A request to the receiving PSP to return funds, in fraud cases or operational failures. |
| **Autoatendimento do MED** | MED self-service | In-app flow that lets the payer contest a Pix for suspected fraud without a human agent. |
| **Laranja** | literally "orange"; money mule | An account, often opened with borrowed or stolen identity, used to receive and pass on scam proceeds. |
| **Pix Booktransfer** | book transfer | A Pix between two accounts at the same PSP. It isn't settled in the SPI, so for MED 2.0 tracing PSPs report these to BCB (deck: TRCK.002 messages, answered with CAMT.025). In the demo, Vento's internal transfer to VEN-003391 is one. |
| **CPF / CNPJ** | Cadastro de Pessoas Físicas / Cadastro Nacional da Pessoa Jurídica | Brazilian tax IDs for individuals and companies. The demo only stores masked synthetic values. |
| **KYC** | Know Your Customer | Customer identification and due diligence. The demo's `kyc_tier` is a synthetic stand-in. |
| **LGPD** | Lei Geral de Proteção de Dados (Lei nº 13.709/2018) | Brazil's general data protection law. With banking secrecy, the reason there's no public transaction-level Pix data. |

### 12.3 DICT API fields, statuses and ISO 20022 messages (ISO: International Organization for Standardization)

| Term | Meaning |
|---|---|
| **MinTransactionAmount, MaxTransactions, HopWindow, MaxHops** | Trace parameters. Minimum value per transaction; maximum number of transactions; maximum time between money coming into an account and leaving it; maximum graph depth. |
| **InfractionAmount** | Amount the receiving PSP must block for that transaction. If the balance is lower, block the whole balance; credits that arrive during analysis are added to the block up to the requested amount. Total blocked never exceeds the transaction's value. |
| **FundsRecoveryId** | Shared by every NI and refund that belongs to the same recovery. |
| **ReporterParticipant** | On each NI, the payer PSP of that specific transaction, which may differ from the PSP that opened the recovery. |
| **SituationType / FraudType** | Fraud cause reported by the payer PSP when opening the recovery / fraud type confirmed by the receiving PSP when it agrees. |
| **AnalysisResult: `agreed` / `disagreed`** | How the receiving PSP closes an NI. `agreed` keeps the block and creates a fraud mark; `disagreed` releases it. A `disagreed` NI makes DICT cancel downstream NIs that no longer have a connected path to the root. |
| **ANALYSED / COMPLETED** | Recovery states. ANALYSED: analysis is over and at least one refundable path exists. COMPLETED: finished, or nothing refundable; all blocks are released. PSPs follow these through `EventNotifications` (`FUNDS_RECOVERY_ANALYSED`, `FUNDS_RECOVERY_COMPLETED`). |
| **RefundAnalysisResult** | How a receiving PSP closes a refund request: `totally_accepted`, `partially_accepted` or `rejected` (with `RefundRejectionReason`: `no_balance`, `account_closure`, `other`). |
| **RefundAccount, RefundTransactionId, EffectiveRefundedAmount** | Account to pay the refund into; ID of the refund payment; amount actually returned. |
| **MonitorAccount** | Was meant to ask the PSP to watch the account for future blocks. Being retired: DICT always sends `false`. |
| **ISO 20022** | International financial messaging standard that SPI messages follow. |
| **pacs.008** | Customer credit transfer: a normal Pix payment. In MED 2.0, PSPs of accounts after the root refund with a pacs.008 where the PSP itself is the payer. |
| **pacs.002** | Payment status report: the receiving PSP's accept or reject of a `pacs.008`, and SPI's settlement confirmation to both PSPs. |
| **pacs.004** | Payment return. The root receiver's PSP refunds with a pacs.004, `codigoDevolucao` = `FR01` (fraud). |
| **IPRT** | Value of the pacs.008 field `finalidadeDaTransacao` (transaction purpose) that MED 2.0 refunds from accounts after the root must use. |
| **TRCK.002 / CAMT.025** | Messages for reporting book transfers to BCB for tracing, and BCB's per-transaction receipt (up to 500 transactions per message). |

### 12.4 Regulation, documents and forums

| Term | Meaning |
|---|---|
| **Regulamento do Pix** | Pix rulebook, annexed to Resolução BCB nº 1 of 12 Aug 2020. |
| **Resolução BCB nº 493/2025** | 28 Aug 2025 amendment to the Pix rulebook that created MED 2.0 and restructured Fórum Pix. |
| **Voto 7/2026–BCB** | 20 Jan 2026 board vote: no penalty proceedings for not implementing MED 2.0 between 2 Feb and 10 May 2026. |
| **IN BCB** | Instrução Normativa: BCB normative instruction. Publishes new versions of the Pix manuals (for example IN 653, 654, 655 and 673 in 2025). |
| **Manual Operacional do DICT** | Operating manual for the DICT, including the Funds Recovery fields (chapter 20). |
| **Manual de Tempos do Pix** | Pix timing manual (for example the 6 h refund execution time). |
| **Requisitos Mínimos para a Experiência do Usuário** | Minimum user experience (UX) requirements, including how PSPs inform users about blocks and refunds. |
| **Guia MED** | BCB implementation guide for Pix refunds, focused on MED. Main source for this glossary. |
| **Fórum Pix** | Consultative forum where BCB and market participants discuss Pix rules. Its discussions aren't final decisions. |
| **GE-Seg** | Grupo Estratégico de Segurança do Pix: Fórum Pix's security group, coordinated by BCB with FEBRABAN as secretariat, that develops anti-fraud guidelines. |
| **FEBRABAN** | Federação Brasileira de Bancos, the Brazilian banks' federation. |
| **Circuito Pix** | BCB briefing sessions for Pix participants. MED 2.0 was presented on 14 Oct 2025 (Dia 1, business rules) and 15 Oct 2025 (Dia 2, information technology and API). |
| **Olinda** | BCB's OData API platform behind the open-data portal (dadosabertos.bcb.gov.br), where the MED fraud statistics are published. |
| **OData** | Open Data Protocol, a REST-based standard for querying data over HTTP (Hypertext Transfer Protocol) in JSON (JavaScript Object Notation) or XML (Extensible Markup Language). |
| **ODbL** | Open Data Commons Open Database License, the license of BCB open data. |

### 12.5 Platform and technical terms

| Term | Meaning |
|---|---|
| **CDC** | Change Data Capture: streaming a database's row changes (insert, update, delete) as events. |
| **Logical replication / WAL / replication slot** | Postgres mechanism `postgres_cdc` reads from. The write-ahead log (WAL) records changes; a replication slot remembers how far a consumer has read, so a restarted pipeline resumes without loss. |
| **Redpanda Connect** | Redpanda's stream-processing and integration engine (inputs, processors, outputs in YAML). |
| **`postgres_cdc`** | Connect input that streams Postgres changes through logical replication. |
| **Bloblang** | Connect's mapping language for transforming messages. |
| **Schema Registry** | Stores message schemas (Avro, Protobuf, JSON). Redpanda SQL and Iceberg topics need a registered schema. |
| **Avro** | Compact binary serialization format with a schema. |
| **Iceberg / Iceberg-enabled topic** | Apache Iceberg is an open table format for data lakes (Parquet files plus metadata). An Iceberg-enabled topic makes Redpanda write the topic's data to an Iceberg table as well. |
| **Parquet** | Columnar file format used by Iceberg. |
| **REST catalog / AWS Glue** | An Iceberg catalog tracks tables and their metadata; Redpanda SQL needs a REST catalog, and AWS Glue offers one. |
| **Redpanda SQL** | PostgreSQL-compatible, read-only OLAP (online analytical processing) engine in Redpanda BYOC that queries topics and their Iceberg history in one statement. |
| **BYOC** | Bring Your Own Cloud: Redpanda Cloud running inside the customer's AWS or GCP (Google Cloud Platform) account. |
| **OLAP** | Online analytical processing: engines tuned for scans and aggregations. |
| **Service account / client credentials** | A Redpanda Cloud identity for programs rather than people. It logs in with a client ID and secret (the OAuth client-credentials flow), which don't expire the way an `rpk cloud login` token does. The engine uses one for Redpanda SQL. |
| **pg wire** | The PostgreSQL wire protocol; any Postgres client (`psql`, `psycopg`, JDBC: Java Database Connectivity) can talk to Redpanda SQL. |
| **CTE / recursive CTE** | Common Table Expression (`WITH …`). Redpanda SQL docs describe only non-recursive, inlined CTEs; `WITH RECURSIVE` support is still to be tested on a live cluster (§10). The trace runs one query per hop either way. |
| **BFS** | Breadth-first search: expanding the graph one hop at a time. |
| **FIFO allocation** | First in, first out: taint follows the oldest outgoing debits first. |
| **SSE** | Server-Sent Events: one-way stream from the backend to the browser. |
| **SVG** | Scalable Vector Graphics: the browser's vector drawing format; the console draws the money trail and the data-flow diagrams in it. |
| **Vite / React** | The console's build tool and UI library ([ui/](../ui/)). |
| **i18n** | Internationalization: the console's text comes in English and Brazilian Portuguese (pt-BR) from [ui/src/i18n.tsx](../ui/src/i18n.tsx). |
| **RDS** | Amazon Relational Database Service (managed Postgres). |
| **Kafka Streams / state store** | Java library for stateful stream processing on Kafka-API topics; the state store holds per-key state (for example per-account counters). |

### 12.6 Sources

- BCB, [Guia de implementação dos procedimentos de devolução no Pix (Guia MED)](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/Guia_MED.pdf)
- BCB, [MED 2.0 Circuito Pix, Dia 1 (14 Oct 2025)](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/MED/MED_2-0_Circuito_Pix-Dia_1.pdf) and [Dia 2 (15 Oct 2025)](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/MED/MED_2-0_Circuito_Pix-Dia_2.pdf)
- BCB, [Voto 7/2026–BCB](https://normativos.bcb.gov.br/Votos/BCB/20267/Voto_do_BC_7_2026.pdf)
- BCB, [Manual Operacional do DICT](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/Regulamento_Pix/X_ManualOperacionaldoDICT.pdf) and [Manual de Padrões para Iniciação do Pix](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/Regulamento_Pix/II_ManualdePadroesparaIniciacaodoPix.pdf)
- BCB, [Manual das Interfaces de Comunicação (ICOM)](https://www.bcb.gov.br/content/estabilidadefinanceira/cedsfn/Manual%20das%20Interfaces%20de%20Comunica%C3%A7%C3%A3o-1.12.pdf)
- BCB, [Relatório anual do SPI 2025](https://www.bcb.gov.br/content/estabilidadefinanceira/relatorios_SPI/relatorio_anual_spi_2025.pdf)
- BCB Fórum Pix: [GE-Seg presentation (Oct 2025)](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/Forum_Pix_Plenaria/20251002-Forum-Pix_Apresentacao_GE-Seg.pdf), [plenary (Mar 2026)](https://www.bcb.gov.br/content/estabilidadefinanceira/pix/Forum_Pix_Plenaria/20260326-Forum_Pix.pdf)
- [Resolução BCB nº 493/2025 (LegisWeb)](https://www.legisweb.com.br/legislacao/?id=482817)
- [BCB open data portal (Olinda OData)](https://dadosabertos.bcb.gov.br/dataset/estatisticas-do-spi-sistema-de-pagamentos-instantaneos/resource/6646bf98-ac08-4417-bb1c-b3a48bbb6a0c)
- Unofficial: Guilherme Branco Stracini, [A arquitetura do PIX vista por dentro: SPI, ISO 20022 e um orçamento de dez segundos](https://guilherme.stracini.com.br/blog/artigos/arquitetura-do-pix-por-dentro-spi-iso-20022-dez-segundos/) (Aug 2026). The author says he built the indirect-participant side of Pix at Banco BS2. The post covers SPI settlement against the PI account (Conta PI), DICT, ISO 20022 messages (`pacs.008`, `pacs.002`) over RSFN, the latency budget, availability targets, reconciliation when a `pacs.002` never arrives, and the EndToEndId as the idempotency key. It doesn't cover MED. Its figures (latency percentiles, the 40 s cap, the 2,000 TPS test) are not checked against BCB manuals and may be out of date.
- Secondary: [Stark Infra on EndToEndId](https://starkinfra.zendesk.com/hc/en-us/articles/42184580226587), [Remitly on ISPB codes](https://www.remitly.com/blog/money-transfer/what-is-an-ispb-code-brazil-bank-identifiers-explained), [Transfeera on MED 2.0](https://transfeera.com/blog/med-pix-2-0/)
