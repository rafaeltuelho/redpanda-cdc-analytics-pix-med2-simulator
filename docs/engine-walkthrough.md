# Walkthrough: run a MED 2.0 recovery by hand

This walkthrough runs one funds recovery stage by stage, without the UI. After each stage you look at the data yourself, in a bank's Postgres and in Redpanda SQL, so you see what the engine saw and what it changed. It takes about 30 minutes.

The rules behind each stage are in the [design doc](../design/pix-med2-demo.md) (§2 stages, §5 tracing and prioritization). The scripted scam and its expected numbers are in §5.2.

## The mental model

Three roles, and one loop:

```
 simulator (plays SPI, the Pix settlement system)
      │ writes the DEBIT and CREDIT legs of each transfer
      ▼
 bank Postgres: aurora, vento, cerrado ◄──────────── psps.py (each bank's MED back office:
      │ CDC (Redpanda Connect, one pipeline per bank)      takes NIs, blocks, decides, refunds)
      ▼                                                          ▲
 topics pix_ledger + med_events (Iceberg-enabled)                │ writes
      │                                                          │
      ▼                                                          │
 Redpanda SQL ─────── reads ──────────► recovery engine (plays DICT: traces, prioritizes,
                                         coordinates; app/med2/recovery.py)
```

- The engine **only reads** through Redpanda SQL, and **only acts** by writing to a bank's Postgres.
- An action counts as done only once CDC brings it back into the topics, where the engine reads it again. This loop is what the demo shows.
- Balances are never stored. Every balance is calculated from the ledger.

## 0. Before you start

You need the BYOC setup from the [README](../README.md#moving-to-byoc-milestone-2) done (`make byoc-setup`), with `RP_BROKERS` set in `.env`. The setup creates the cluster's topics and tables but loads no data.

Open three terminals in the repository root:

| Terminal | Use |
|---|---|
| A | Commands from this walkthrough |
| B | The engine's API (`make api`) |
| C | `make logs`, to watch the three CDC pipelines |

### Start the banks and load the history

In terminal A, start Postgres and the three CDC pipelines:

```bash
make up
```

Load the banks' data, once per clean state:

```bash
make data
```

It creates about 6,000 accounts and 90 days of history: about 120,000 transfers and 244,000 ledger rows. It also plants what the engine will find later: the mules' young accounts and KYC tiers, M3's many inbound transfers from strangers, the earlier recovery that marked M2, and the shop's steady sales. It takes a few minutes, and CDC keeps streaming for a little while after it ends.

**Starting over.** `make reset` stops everything and deletes the banks' Postgres data and replication slots. It doesn't touch the BYOC topics or their Iceberg tables, so after `make reset`, `make up` and `make data`, Redpanda SQL holds two copies of the history. The recovery amounts stay the same, because the trace follows only the new scam's transfers. The history counts double, though, and earlier runs' NIs stay as prior MED marks. For a fully clean cluster:

1. Delete the two topics.
2. Run `make byoc-teardown` to delete their Glue tables and S3 files (see [Tear down after the demo](../README.md#tear-down-after-the-demo)).
3. Run `make byoc-setup` to create them again.
4. Run `make reset`, `make up` and `make data`.

This sequence hasn't been tested on a live cluster yet.

### Check that everything is running

```bash
make status
```

```bash
make topics
```

`make status` shows rows per bank and an `active` replication slot for each. `make topics` shows the record counts in BYOC; they should match the ledger row totals.

Two shells you'll use throughout:

```bash
make sql
```

```bash
make pg BANK=vento
```

`make sql` opens psql on Redpanda SQL; `make pg` opens psql on one bank's Postgres (`aurora`, `vento` or `cerrado`). Neither needs psql installed: both run the psql inside the Postgres container. Leave a shell with `\q`.

## 1. The raw material

The queries in this walkthrough use the table names for an empty `TOPIC_PREFIX`, the default. If you set one in `.env`, add it to each name, as in `default_redpanda_catalog=>dev_pix_ledger`.

In `make sql`, look at one ledger row and its columns:

```sql
SELECT * FROM default_redpanda_catalog=>pix_ledger LIMIT 1;
```

Things to notice:
- `ispb` and `institution`: the pipeline added them; the bank's table doesn't have them.
- `kyc_tier` and `account_opened_at`: the pipeline looked these up in the bank's `accounts` table, through a cache.
- `cdc_op` and `cdc_commit_ts`: CDC metadata.
- `redpanda`: a column Redpanda SQL adds, with the record's partition, offset, timestamp and key. The key is the end-to-end ID, so both legs of a transfer land in the same partition.

Now the history the prioritization step will use later. These rows are 90 days old, and most of them now live only in Iceberg.

```sql
-- M3: a 9-day-old account receiving from many strangers
SELECT COUNT(*) AS inbound, COUNT(DISTINCT counterparty_acct) AS senders, MIN(occurred_at) AS first_seen
FROM default_redpanda_catalog=>pix_ledger
WHERE account_id = 'VEN-003391' AND direction = 'CREDIT';

-- M2: marked as a fraudster in an earlier recovery
SELECT recovery_id, ni_id, status, updated_at
FROM default_redpanda_catalog=>med_events
WHERE source_table = 'infraction_reports' AND account_id = 'CER-001982';

-- The shop: a long-lived business account with steady sales
SELECT COUNT(*) AS sales_90d FROM default_redpanda_catalog=>pix_ledger
WHERE account_id = 'CER-000088' AND direction = 'CREDIT';
```

## 2. The scam

Terminal A. Speed 4 spreads the chain over about a minute, so you can watch it:

```bash
cd simulator && uv run med2sim.py scam --speed 4 && cd ..
```

What happens:
- Lines starting with `stage:` reset the mules to their starting balances (M1 R$200, the others R$0), and Ana to R$12,480 with a transfer from her employer (`CER-000101`). This undoes the money earlier runs moved, so the numbers are always the same.
- Then six transfers: victim → M1 R$5,000 (the root transaction), M1 → M2, M3 and the shop, M2 → M4, and M4's cash-out.

Terminal C shows one `cdc insert ledger_entries -> pix_ledger` line per leg, with the account, direction, amount and counterparty. Set `CDC_LOG=false` in `.env` and run `make up` to turn these lines off. In `make pg BANK=vento`, see both legs of the M1 → M3 book transfer (same bank, same end-to-end ID):

```sql
SELECT end_to_end_id, account_id, direction, amount_cents, occurred_at
FROM ledger_entries WHERE account_id IN ('VEN-000417', 'VEN-003391')
ORDER BY occurred_at DESC LIMIT 6;
```

The same transfers are already in Redpanda SQL (`make sql`):

```sql
SELECT occurred_at, direction, amount_cents, counterparty_acct, entry_type
FROM default_redpanda_catalog=>pix_ledger
WHERE account_id = 'VEN-000417' ORDER BY occurred_at DESC LIMIT 6;
```

M1 received R$5,000 and sent R$3,000 + R$1,500 + R$450 = R$4,950. With its own R$200, R$250 is left.

## 3. Instauração: the victim reports

```bash
make report
```

It prints the new recovery ID. Keep it in a variable in terminal A; the rest of the walkthrough uses it:

```bash
R=REC-2026-11-0000
```

Replace `REC-2026-11-0000` with the ID `make report` printed.

The report is a row in **Aurora's** Postgres (the victim's bank, the payer PSP). DICT learns about it only through CDC. Check `make sql`:

```sql
SELECT recovery_id, status, contested_cents, root_e2e_id, updated_at
FROM default_redpanda_catalog=>med_events
WHERE source_table = 'funds_recoveries' ORDER BY updated_at DESC LIMIT 3;
```

Start the engine's API in terminal B:

```bash
make api
```

Back in terminal A, ask the engine which recoveries it sees:

```bash
curl -s localhost:8000/api/recoveries | jq '.[0]'
```

## 4. Rastreio: follow the money

This is the core of MED 2.0. MED 1.0 could block money only at the first account that received it. Rastreio follows the money past that account, so the banks can block it wherever it went next.

The trace builds a graph:
- **Nodes** are accounts.
- **Edges** are transfers.
- Each edge carries its **taint**: how much of the transfer is the victim's money.

It starts from the root transaction and grows one ring at a time. Each ring is one Redpanda SQL query that asks: **where did the scam money go from these accounts?** The accounts a query asks about are the **frontier**.

### Run it

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/trace -H 'Content-Type: application/json' -d '{}' | jq -r '.trace.edges[] | "hop \(.hop)  \(.src) -> \(.dst)  \(.taint) of \(.amount)  \(.state)"'
```

You get six edges: the root edge (hop 0), five more in hops 1 to 3, and the cash-out as the last edge. Where the trail stops for each account:

```bash
curl -s localhost:8000/api/recoveries/$R | jq -r '.trace.nodes[] | select(.kind == "account") | "\(.account_id)  in \(.taint_in)  out \(.taint_out)  stop: \(.stop)"'
```

`in` is the taint that reached the account, `out` is the taint it passed on, and `in` − `out` is still there to block.

### What happens, query by query

| Query | Frontier (window starts when its taint arrived) | Rows back | What the engine does with them |
|---|---|---|---|
| Root lookup (hop 0) | — | Victim → M1 R$5,000 | M1 gets R$5,000 of taint and becomes the first frontier |
| Hop 1 | M1 | → M2 R$3,000, → M3 R$1,500, → shop R$450 | FIFO: all three are fully tainted. R$50 of taint stays at M1 |
| Hop 2 | M2, M3, shop | M2 → M4 R$2,500 | M2's R$2,500 is fully tainted, and R$500 stays at M2. M3 and the shop send nothing, so they're `at_rest` |
| Hop 3 | M4 | Cash-out R$1,000 | The money leaves Pix: the cash-out edge, and M4's stop is `cash_out`. R$1,500 stays at M4 |

There's no hop 4, because the frontier is empty.

**The root lookup** finds the victim's payment by its end-to-end ID. It pairs the DEBIT leg (the victim's bank) with the CREDIT leg (the receiver's bank). The taint is the smaller of the payment and the contested amount, R$5,000 here. The time M1 was credited starts M1's `HopWindow`.

**Each hop query** is a self-join of `pix_ledger` on the end-to-end ID:
- `d`, the DEBIT leg, is money leaving a frontier account.
- `c`, the CREDIT leg, shows where it arrived, and the receiver's KYC tier and account age.

The `WHERE` clause holds three of the four DICT parameters:
- **`MinTransactionAmount`:** `d.amount_cents >= …`.
- **`HopWindow`, one condition per frontier account:** the account, plus `d.occurred_at` from when its taint arrived until that time plus the window. Each account has its own clock: M2's window starts when M2 was credited, not when the victim paid.
- **Transfer types:** `d.entry_type IN ('PIX', 'CASH_OUT')`, so MED refunds from earlier runs are never traced.

It's a `LEFT JOIN`. A debit whose credit leg hasn't reached the topic yet comes back with an empty `c`, and becomes an **in-flight** edge (§9).

**What the SQL doesn't do:** it returns every qualifying debit, not only the tainted ones. The engine applies the rest in Python ([trace.py](../app/med2/trace.py)):
- **FIFO:** each account's debits take its taint oldest first, until the taint runs out. Later debits aren't tainted, and they don't become edges.
- **`MaxTransactions`:** a counter across all hops.
- **`MaxHops`:** the loop's limit.
- **The next frontier:** the receivers, each with its taint and the time it arrived.
- **Stop reasons:** `at_rest`, `cash_out`, `max_hops`, `max_transactions` or `in_flight`.

**How the taint is shared (FIFO):** M1 received R$5,000 of scam money, on top of its own R$200. Its next debits take the scam money oldest first:

| M1 | Taint left | Balance |
|---|---|---|
| Victim pays R$5,000 | 5,000 | 5,200 |
| → M2 R$3,000 | 2,000 | 2,200 |
| → M3 R$1,500 | 500 | 700 |
| → shop R$450 | 50 | 250 |

R$50 of scam money stays at M1, with M1's own R$200. If M1 had sent R$6,000 in one transfer, only R$5,000 of it would be tainted.

Redpanda SQL has no `WITH RECURSIVE`, so the engine runs one query per hop, which also makes each ring a visible step on stage. For what one recursive statement would look like, and what it would still miss, see [Why the trace runs one query per hop](recursive-trace.md).

### Showcase: Redpanda SQL before the UI

To show Redpanda SQL on stage before the UI, run these in `make sql` after `make scam`. Replace the end-to-end ID with the `root transaction:` line `make scam` printed.

> **Partly tested.** Query 2 ran on the cluster on 30 Nov 2026 and returned the same rows as the engine's hop 1 statement. The others haven't been run yet, in particular the chained `WITH` of queries 3 and 4. Test them before going on stage. If one fails, paste the engine's statement from `/api/queries` instead (see "Trace it yourself in SQL" below).

**1. The root transaction, its two legs joined across two banks:**

```sql
SELECT d.institution AS payer_bank, d.account_id AS payer,
       c.institution AS receiver_bank, c.account_id AS receiver,
       d.amount_cents, c.occurred_at AS credited_at
FROM default_redpanda_catalog=>pix_ledger d
JOIN default_redpanda_catalog=>pix_ledger c
  ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
WHERE d.direction = 'DEBIT' AND d.end_to_end_id = 'E1111…';
```

What to say: two banks' ledgers, streamed by CDC into one topic, joined on the Pix end-to-end ID.

**2. Hop 1: where M1 sent the money within `HopWindow`.** The window starts at the root's credit time, which a plain `WITH` provides, so you don't paste a timestamp:

```sql
WITH root AS (
  SELECT c.ispb, c.account_id, c.occurred_at AS arrived
  FROM default_redpanda_catalog=>pix_ledger d
  JOIN default_redpanda_catalog=>pix_ledger c
    ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
  WHERE d.direction = 'DEBIT' AND d.end_to_end_id = 'E1111…'
)
SELECT d.account_id AS from_acct, c.institution AS to_bank, c.account_id AS to_acct,
       d.amount_cents, d.occurred_at - r.arrived AS after_arrival
FROM root r
JOIN default_redpanda_catalog=>pix_ledger d
  ON d.ispb = r.ispb AND d.account_id = r.account_id AND d.direction = 'DEBIT'
 AND d.occurred_at >= r.arrived AND d.occurred_at < r.arrived + INTERVAL '6 hours'
 AND d.amount_cents >= 5000 AND d.entry_type IN ('PIX', 'CASH_OUT')
LEFT JOIN default_redpanda_catalog=>pix_ledger c
  ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
ORDER BY d.occurred_at;
```

Expect three rows: M2, M3 and the shop, seconds after the money arrived. What to say: this is one ring of the graph, and the engine runs one of these per hop.

**3. Hop 2: where the money went from M2, M3 and the shop.** Hop 1's receivers become a second `WITH`, `hop1`, each with the time its money arrived. Each account's window starts at its own arrival time:

```sql
WITH root AS (
  SELECT c.ispb, c.account_id, c.occurred_at AS arrived
  FROM default_redpanda_catalog=>pix_ledger d
  JOIN default_redpanda_catalog=>pix_ledger c
    ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
  WHERE d.direction = 'DEBIT' AND d.end_to_end_id = 'E1111…'
),
hop1 AS (
  SELECT c.ispb, c.account_id, c.occurred_at AS arrived
  FROM root f
  JOIN default_redpanda_catalog=>pix_ledger d
    ON d.ispb = f.ispb AND d.account_id = f.account_id AND d.direction = 'DEBIT'
   AND d.occurred_at >= f.arrived AND d.occurred_at < f.arrived + INTERVAL '6 hours'
   AND d.amount_cents >= 5000 AND d.entry_type IN ('PIX', 'CASH_OUT')
  JOIN default_redpanda_catalog=>pix_ledger c
    ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
)
SELECT d.account_id AS from_acct, c.institution AS to_bank, c.account_id AS to_acct,
       d.amount_cents, d.occurred_at - f.arrived AS after_arrival
FROM hop1 f
JOIN default_redpanda_catalog=>pix_ledger d
  ON d.ispb = f.ispb AND d.account_id = f.account_id AND d.direction = 'DEBIT'
 AND d.occurred_at >= f.arrived AND d.occurred_at < f.arrived + INTERVAL '6 hours'
 AND d.amount_cents >= 5000 AND d.entry_type IN ('PIX', 'CASH_OUT')
LEFT JOIN default_redpanda_catalog=>pix_ledger c
  ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
ORDER BY d.occurred_at;
```

Expect one row: M2 → M4 (`AUR-120577`) R$2,500. M3 and the shop send nothing, so the money is still there. The `JOIN` inside `hop1` drops edges with no credit leg, because a cash-out ends its branch.

**4. Hop 3: where the money went from M4.** One more `WITH`, `hop2`, built from `hop1`:

```sql
WITH root AS (
  SELECT c.ispb, c.account_id, c.occurred_at AS arrived
  FROM default_redpanda_catalog=>pix_ledger d
  JOIN default_redpanda_catalog=>pix_ledger c
    ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
  WHERE d.direction = 'DEBIT' AND d.end_to_end_id = 'E1111…'
),
hop1 AS (
  SELECT c.ispb, c.account_id, c.occurred_at AS arrived
  FROM root f
  JOIN default_redpanda_catalog=>pix_ledger d
    ON d.ispb = f.ispb AND d.account_id = f.account_id AND d.direction = 'DEBIT'
   AND d.occurred_at >= f.arrived AND d.occurred_at < f.arrived + INTERVAL '6 hours'
   AND d.amount_cents >= 5000 AND d.entry_type IN ('PIX', 'CASH_OUT')
  JOIN default_redpanda_catalog=>pix_ledger c
    ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
),
hop2 AS (
  SELECT c.ispb, c.account_id, c.occurred_at AS arrived
  FROM hop1 f
  JOIN default_redpanda_catalog=>pix_ledger d
    ON d.ispb = f.ispb AND d.account_id = f.account_id AND d.direction = 'DEBIT'
   AND d.occurred_at >= f.arrived AND d.occurred_at < f.arrived + INTERVAL '6 hours'
   AND d.amount_cents >= 5000 AND d.entry_type IN ('PIX', 'CASH_OUT')
  JOIN default_redpanda_catalog=>pix_ledger c
    ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
)
SELECT d.account_id AS from_acct, c.institution AS to_bank, c.account_id AS to_acct,
       d.amount_cents, d.occurred_at - f.arrived AS after_arrival
FROM hop2 f
JOIN default_redpanda_catalog=>pix_ledger d
  ON d.ispb = f.ispb AND d.account_id = f.account_id AND d.direction = 'DEBIT'
 AND d.occurred_at >= f.arrived AND d.occurred_at < f.arrived + INTERVAL '6 hours'
 AND d.amount_cents >= 5000 AND d.entry_type IN ('PIX', 'CASH_OUT')
LEFT JOIN default_redpanda_catalog=>pix_ledger c
  ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
ORDER BY d.occurred_at;
```

Expect one row: M4's cash-out of R$1,000, with `to_bank` and `to_acct` empty, because the money left Pix. A hop 4 would return nothing.

What to say: without recursion, each hop's statement carries every hop before it, so it grows by one `WITH` per ring. The engine doesn't do this. It runs each hop's query with the frontier filled in, after applying FIFO (first in, first out) in Python. These hand-written queries skip FIFO: every receiver joins the next frontier, even one that got only untainted money. In this scam every hop 1 transfer is fully tainted, so they find the same edges as the engine. See [Why the trace runs one query per hop](recursive-trace.md) for what one recursive statement would still miss.

**5. The history behind the scores, live and Iceberg in one query:**

```sql
SELECT account_id, COUNT(*) AS inbound_90d, COUNT(DISTINCT counterparty_acct) AS senders,
       MIN(occurred_at) AS first_seen
FROM default_redpanda_catalog=>pix_ledger
WHERE account_id IN ('VEN-000417', 'VEN-003391', 'CER-000088') AND direction = 'CREDIT'
  AND occurred_at >= NOW() - INTERVAL '90 days'
GROUP BY account_id ORDER BY account_id;
```

What to say: the scam's rows are seconds old and still in the topic. The rest goes back 90 days and lives only in Iceberg, because the topic keeps one hour. M3 is 9 days old with transfers from many strangers. The shop has a steady stream of sales.

### Trace it yourself in SQL

`/api/queries` lists every Redpanda SQL statement the engine has run since `make api` started, in order: `seq`, `stage`, `title`, latency, row count and the SQL with its parameters already filled in. Each trace call adds a new set, so take the statements from the last root lookup onwards. An overview:

```bash
curl -s localhost:8000/api/queries | jq -r '([to_entries[] | select(.value.title | startswith("Root transaction")) | .key] | last) as $i | .[$i:][] | select(.stage == "Rastreio") | "\(.seq)  \(.ms) ms  \(.rows) rows  \(.title)"'
```

The full statements, ready to paste into `make sql`:

```bash
curl -s localhost:8000/api/queries | jq -r '([to_entries[] | select(.value.title | startswith("Root transaction")) | .key] | last) as $i | .[$i:][] | select(.stage == "Rastreio") | "-- \(.seq) \(.title)\n\(.sql);\n"'
```

Run them in order and compare each result with the table above:
- **Root lookup:** one row, M1's credit time in `credited_at`.
- **Hop 1:** M1's three debits. The frontier filter uses M1's `credited_at` from the root row.
- **Hop 2:** M2's debit to M4. The filter uses M2's, M3's and the shop's credit times from hop 1.
- **Hop 3:** M4's cash-out. The cash-out has no credit leg: the money left Pix.

The FIFO shares are the one thing to work out by hand. Go down each account's rows in `debited_at` order and subtract until the taint runs out. If the trace had to wait for a credit leg, you'll also see "did the in-flight transfers land?" queries between hops.

**Try the four DICT parameters.** Re-tracing is safe until you run Bloqueio:

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/trace -H 'Content-Type: application/json' -d '{"max_hops": 1}' | jq -r '.trace.nodes[] | select(.kind == "account") | "\(.account_id) \(.stop)"'
```

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/trace -H 'Content-Type: application/json' -d '{"min_transaction_amount": 50000}' | jq -r '.trace.edges[] | .dst'
```

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/trace -H 'Content-Type: application/json' -d '{"hop_window_s": 10}' | jq -r '.trace.nodes[] | select(.kind == "account") | "\(.account_id) \(.stop)"'
```

| Parameter | What changes |
|---|---|
| `max_hops: 1` | The trace stops after M1's transfers; M2, M3 and the shop end with `max_hops` |
| `min_transaction_amount: 50000` (R$500) | The shop's R$450 is no longer traced |
| `hop_window_s: 10` | At speed 4, M1's first debit came about 13 s after the money arrived, so nothing qualifies: M1 is `at_rest`, and the trail ends where MED 1.0 would have ended |

Run the default trace again before moving on:

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/trace -H 'Content-Type: application/json' -d '{}' | jq '.summary.accounts_traced'
```

## 5. Priorização: who gets an NI

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/prioritize | jq -r '.scores[] | "\(if .prioritized then "NI #\(.priority)" else "no NI" end)  \(.account_id)  risk \(.risk)  score \(.score)  \(.reasons | join("; "))"'
```

- The score is tainted amount × risk. Risk comes from two queries, both visible in `/api/queries`: 90 days of inbound history from `pix_ledger`, and earlier accepted NIs from `med_events`. The weights are in design §5.1.
- The root's receiver (M1) always gets NI #1.
- The shop has risk 0: a 6-year-old business account with about 900 sales. It gets no NI, so its R$450 is lost. This is a deliberate trade-off: freezing a legitimate shop costs more than R$450.
- From your second run on, the mules also carry marks from earlier runs ("marked as fraudster ... last today"). That changes the NI order, but not the amounts.

## 6. Bloqueio: send NIs, banks block

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/block | jq -r '.nis[] | "\(.ni_id)  \(.account_id)  asked \(.amount)  blocked \(.blocked)  \(.status)"'
```

For each prioritized account, the engine writes an NI into that bank's `infraction_reports`. The bank then blocks `min(available balance, amount asked)`, and the engine waits until CDC shows every NI as `BLOCKED`. Two rules to see in the numbers:
- **Asked:** the root NI asks for the contested R$5,000. Each NI after it asks for the tainted amount that reached that account, never more than was asked at the account it came from.
- **Blocked:** M1 is asked for R$5,000 but only R$250 is left, so R$250 is blocked. M4 is asked for R$2,500 but has R$1,500 after the cash-out.

> **Once you block, finish the recovery.** A block holds the money until Devolução and Conclusão release it (step 8). A bank blocks only what is available: the ledger balance minus what other NIs already hold. The next `make scam` resets the mules' ledger balances, but it doesn't release blocks from a recovery you left unfinished. So if you stop here and start a new run, from the CLI or the UI, those old blocks hold all of the new money and the new run recovers about R$0. Run analysis and refund on this recovery first. Before Bloqueio, nothing has been written to the banks, so you can stop at Rastreio or Priorização and start over.

Look at it from Cerrado's side (`make pg BANK=cerrado`):

```sql
SELECT ni_id, account_id, infraction_amount_cents, blocked_cents, status, updated_at
FROM infraction_reports ORDER BY updated_at DESC LIMIT 3;
```

And as DICT sees it through CDC (`make sql`). There are two events per NI, `RECEIVED` then `BLOCKED`, because the bank wrote twice:

```sql
SELECT updated_at, ni_id, account_id, status, blocked_cents
FROM default_redpanda_catalog=>med_events
WHERE source_table = 'infraction_reports' AND recovery_id = 'REC-2026-11-0000'
ORDER BY updated_at;
```

Replace `REC-2026-11-0000` with your recovery ID.

## 7. Análise: banks accept or reject

Accept everything:

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/analysis -H 'Content-Type: application/json' -d '{}' | jq -r '.events[-1].text'
```

Or, instead, have Cerrado reject M2's NI:

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/analysis -H 'Content-Type: application/json' -d '{"reject": ["CER-001982"]}' | jq -r '.nis[] | "\(.account_id)  \(.status)  connected: \(.connected)"'
```

Run one or the other; re-running analysis changes the decisions.

Each NI keeps its decision in `decision` (`AGREED` or `DISAGREED`). Its `status` moves on to `CLOSED` at Conclusão, so read `decision` to see what the bank decided after the refunds.

**Connected-branch rule:** an account can be refunded only if every NI on its path from the root was accepted. M4's money came through M2, so rejecting M2 also cuts off M4. M4's NI was accepted, so M4 is still marked as a fraudster, but its branch can't be refunded. Recovery drops from R$3,750 to R$1,750.

## 8. Devolução and Conclusão: refunds

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/refund | jq '.summary'
```

Refunds go out one at a time: the root's receiver first, then by priority, each capped at what the victim is still owed. Each refund is a new pair of ledger rows: a debit at the mule's bank and a credit at Aurora, both with `entry_type = 'MED_REFUND'` and the recovery ID. The engine checks the total in Redpanda SQL before closing. Leftover blocks (disconnected branches) are released.

See the refunds in `make sql`:

```sql
SELECT occurred_at, account_id, direction, amount_cents, counterparty_acct, end_to_end_id
FROM default_redpanda_catalog=>pix_ledger
WHERE recovery_id = 'REC-2026-11-0000' AND entry_type = 'MED_REFUND'
ORDER BY occurred_at;
```

- M1's refund ID starts with `D`: it returns the original payment (ISO 20022 `pacs.004`).
- The others start with `E`: each is a new Pix payment from the mule's bank to the victim (`pacs.008`).

The whole case as one timeline, every row of it delivered by CDC:

```sql
SELECT updated_at, source_table, status, ni_id, account_id, blocked_cents, recovered_cents
FROM default_redpanda_catalog=>med_events
WHERE recovery_id = 'REC-2026-11-0000' ORDER BY updated_at;
```

Expected result: R$3,750 recovered (75%) against R$250 for MED 1.0 (5%), or R$1,750 (35%) if you rejected M2.

Check that the money reached the victim, from Aurora's side (`make pg BANK=aurora`). These are the refunds' credit legs in the victim's own ledger:

```sql
SELECT account_id, COUNT(*) AS refunds,
       'R$' || TRIM(to_char(SUM(amount_cents) / 100.0, '999,999,990.00')) AS refunded
FROM ledger_entries
WHERE direction = 'CREDIT' AND account_id = 'AUR-118204'
  AND entry_type = 'MED_REFUND' AND recovery_id = 'REC-2026-11-0000'
GROUP BY account_id;
```

Replace `REC-2026-11-0000` with your recovery ID. Expect 4 refunds totalling `R$3,750.00` (M1, M2, M3 and M4), or 2 totalling `R$1,750.00` (M1 and M3) if you rejected M2. The division by 100 is only for display: the ledger keeps integer centavos.

DICT sees the same total through CDC. The same query on `pix_ledger`, in `make sql`:

```sql
SELECT account_id, COUNT(*) AS refunds,
       'R$' || TRIM(to_char(SUM(amount_cents) / 100.0, '999,999,990.00')) AS refunded
FROM default_redpanda_catalog=>pix_ledger
WHERE direction = 'CREDIT' AND account_id = 'AUR-118204'
  AND entry_type = 'MED_REFUND' AND recovery_id = 'REC-2026-11-0000'
GROUP BY account_id;
```

Both queries were tested on 30 Nov 2026. Redpanda SQL's `to_char` doesn't support the `FM` modifier, which drops the padding: it prints `FM` as text. That's why both queries use `TRIM` instead.

## 9. Bumps: what happens when a bank's pipeline stops

These are the stage moments planned for milestone 5. Try them now to see how the engine behaves.

### A pipeline is down during the scam

```bash
docker-compose stop connect-cerrado
```

```bash
cd simulator && uv run med2sim.py scam --speed 4 && cd ..
```

```bash
make report
```

Set `R` to the new ID, then trace:

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/trace -H 'Content-Type: application/json' -d '{}' | jq -r '.trace.edges[] | "\(.src) -> \(.dst)  \(.state)"'
```

Vento's debits to M2 and to the shop are in the topic, but Cerrado's credit legs aren't, so both edges are `in_flight` (a dashed edge in the UI). The trail stalls at the Cerrado boundary. Postgres keeps the changes in Cerrado's replication slot (`make status` shows it `INACTIVE` and growing). Restart the pipeline:

```bash
docker-compose start connect-cerrado
```

Give it about 15 seconds, then trace again. Both edges are now `settled`, and the trail continues through M2 to M4 and the cash-out. Nothing was lost.

### A pipeline is down when the banks block

Start from a trace with every edge `settled` (Cerrado's pipeline running), so M2 and M4 are in it. Block needs the prioritize step first:

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/prioritize | jq -r '.scores[] | "\(if .prioritized then "NI #\(.priority)" else "no NI" end)  \(.account_id)"'
```

Then stop Cerrado and block:

```bash
docker-compose stop connect-cerrado
```

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/block | jq .
```

After 60 seconds (`CDC_TIMEOUT_S`), the engine gives up and names the NI that CDC never delivered: Cerrado blocked the money in its own Postgres, but DICT can't see that yet. Start the pipeline and run `block` again. It finishes with the same amounts, because re-running a stage is safe.

## 10. The shortcut

Every stage in one command, printing the queries and their latency:

```bash
make recover
```

```bash
make recover ARGS="--reject CER-001982 --sql"
```

`make recover` takes the newest `OPEN` recovery, so run `make scam` and `make report` first. It runs in its own process, so it doesn't need `make api`.

The web console (`make ui`, milestone 4) runs the same stages from the browser, one story step at a time, including the scam and the report; see the [README](../README.md#milestone-4-the-web-console). It only follows a run it started itself: its first steps play a new scam and open a new recovery, so it never picks up a recovery you started from the CLI. Before switching to the console, finish any CLI recovery you have already blocked (see Bloqueio).

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `no OPEN recovery in med_events yet` | Run `make report`, or check that Aurora's pipeline is running (`make ps`) |
| `CDC hasn't delivered ... after 60 s` | A bank's pipeline is stopped. `make up` starts it again; then re-run the stage |
| Numbers differ from 75% / 5% | Earlier runs moved money. `make scam` resets the mules; run it again rather than reusing an old scam |
| A new run blocks about R$0 | An earlier recovery was blocked but never refunded, and its NIs still hold the mules' money. `make scam` doesn't release them. Run analysis and refund on that recovery, then start a new scam |
| `run the trace step first` | The engine keeps cases in memory; restarting `make api` forgets them. Run `trace` again |
| Redpanda SQL login fails | Without `RPSQL_CLIENT_ID` in `.env`, the rpk token expired: `rpk cloud login`, or run `make byoc-setup ARGS="--steps sqlauth"` and restart `make api`. With it, check that the service account still exists |
