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

You need the BYOC setup from the [README](../README.md#moving-to-byoc-m2) done (`make byoc-setup`, then `make reset`, `make up`, `make data`).

Open three terminals in the repository root:

| Terminal | Use |
|---|---|
| A | Commands from this walkthrough |
| B | The engine's API (`make api`) |
| C | `make logs`, to watch the three CDC pipelines |

Check that everything is running (terminal A):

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

In `make sql`, look at one ledger row and its columns:

```sql
SELECT * FROM default_redpanda_catalog=>dev_pix_ledger LIMIT 1;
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
FROM default_redpanda_catalog=>dev_pix_ledger
WHERE account_id = 'VEN-003391' AND direction = 'CREDIT';

-- M2: marked as a fraudster in an earlier recovery
SELECT recovery_id, ni_id, status, updated_at
FROM default_redpanda_catalog=>dev_med_events
WHERE source_table = 'infraction_reports' AND account_id = 'CER-001982';

-- The shop: a long-lived business account with steady sales
SELECT COUNT(*) AS sales_90d FROM default_redpanda_catalog=>dev_pix_ledger
WHERE account_id = 'CER-000088' AND direction = 'CREDIT';
```

## 2. The scam

Terminal A. Speed 4 spreads the chain over about a minute, so you can watch it:

```bash
cd simulator && uv run med2sim.py scam --speed 4 && cd ..
```

What happens:
- Lines starting with `stage:` reset the mules to their starting balances (M1 R$200, the others R$0). This undoes the money earlier runs moved, so the numbers are always the same.
- Then six transfers: victim → M1 R$5,000 (the root transaction), M1 → M2, M3 and the shop, M2 → M4, and M4's cash-out.

Terminal C stays quiet: the pipelines log only startups, warnings and errors, and the records flow anyway. In `make pg BANK=vento`, see both legs of the M1 → M3 book transfer (same bank, same end-to-end ID):

```sql
SELECT end_to_end_id, account_id, direction, amount_cents, occurred_at
FROM ledger_entries WHERE account_id IN ('VEN-000417', 'VEN-003391')
ORDER BY occurred_at DESC LIMIT 6;
```

The same transfers are already in Redpanda SQL (`make sql`):

```sql
SELECT occurred_at, direction, amount_cents, counterparty_acct, entry_type
FROM default_redpanda_catalog=>dev_pix_ledger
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
FROM default_redpanda_catalog=>dev_med_events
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

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/trace -H 'Content-Type: application/json' -d '{}' | jq -r '.trace.edges[] | "hop \(.hop)  \(.src) -> \(.dst)  \(.taint) of \(.amount)  \(.state)"'
```

You get six edges in three hops, and the cash-out as the last edge. Where the trail stops for each account:

```bash
curl -s localhost:8000/api/recoveries/$R | jq -r '.trace.nodes[] | select(.kind == "account") | "\(.account_id)  in \(.taint_in)  out \(.taint_out)  stop: \(.stop)"'
```

Now look at the SQL the engine ran:

```bash
curl -s 'localhost:8000/api/queries' | jq -r '.[] | select(.stage == "Rastreio") | "\(.ms) ms  \(.rows) rows  \(.title)"'
```

```bash
curl -s 'localhost:8000/api/queries' | jq -r '[.[] | select(.title | startswith("Hop 1"))][-1].sql'
```

Copy that hop 1 statement into `make sql` and run it yourself. It's a self-join of `pix_ledger` on the end-to-end ID: the debit leg (money leaving the frontier account) paired with its credit leg (money arriving). The frontier filter gives each account its own time window, which starts when the scam money arrived. Redpanda SQL has no `WITH RECURSIVE`, so the engine runs one of these per hop. You can confirm that yourself:

```sql
WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT i FROM n;
```

**How the taint is shared (FIFO):** M1 received R$5,000 of scam money. Its next debits take that money oldest first: R$3,000 to M2, R$1,500 to M3, R$450 to the shop. That's R$4,950; R$50 of scam money stays at M1, with M1's own R$200.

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

Look at it from Cerrado's side (`make pg BANK=cerrado`):

```sql
SELECT ni_id, account_id, infraction_amount_cents, blocked_cents, status, updated_at
FROM infraction_reports ORDER BY updated_at DESC LIMIT 3;
```

And as DICT sees it through CDC (`make sql`). There are two events per NI, `RECEIVED` then `BLOCKED`, because the bank wrote twice:

```sql
SELECT updated_at, ni_id, account_id, status, blocked_cents
FROM default_redpanda_catalog=>dev_med_events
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

**Connected-branch rule:** an account can be refunded only if every NI on its path from the root was accepted. M4's money came through M2, so rejecting M2 also cuts off M4. M4's NI was accepted, so M4 is still marked as a fraudster, but its branch can't be refunded. Recovery drops from R$3,750 to R$1,750.

## 8. Devolução and Conclusão: refunds

```bash
curl -s -X POST localhost:8000/api/recoveries/$R/refund | jq '.summary'
```

Refunds go out one at a time: the root's receiver first, then by priority, each capped at what the victim is still owed. Each refund is a new pair of ledger rows: a debit at the mule's bank and a credit at Aurora, both with `entry_type = 'MED_REFUND'` and the recovery ID. The engine checks the total in Redpanda SQL before closing. Leftover blocks (disconnected branches) are released.

See the refunds in `make sql`:

```sql
SELECT occurred_at, account_id, direction, amount_cents, counterparty_acct, end_to_end_id
FROM default_redpanda_catalog=>dev_pix_ledger
WHERE recovery_id = 'REC-2026-11-0000' AND entry_type = 'MED_REFUND'
ORDER BY occurred_at;
```

- M1's refund ID starts with `D`: it returns the original payment (ISO 20022 `pacs.004`).
- The others start with `E`: each is a new Pix payment from the mule's bank to the victim (`pacs.008`).

The whole case as one timeline, every row of it delivered by CDC:

```sql
SELECT updated_at, source_table, status, ni_id, account_id, blocked_cents, recovered_cents
FROM default_redpanda_catalog=>dev_med_events
WHERE recovery_id = 'REC-2026-11-0000' ORDER BY updated_at;
```

Expected result: R$3,750 recovered (75%) against R$250 for MED 1.0 (5%), or R$1,750 (35%) if you rejected M2.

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

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `no OPEN recovery in med_events yet` | Run `make report`, or check that Aurora's pipeline is running (`make ps`) |
| `CDC hasn't delivered ... after 60 s` | A bank's pipeline is stopped. `make up` starts it again; then re-run the stage |
| Numbers differ from 75% / 5% | Earlier runs moved money. `make scam` resets the mules; run it again rather than reusing an old scam |
| `run the trace step first` | The engine keeps cases in memory; restarting `make api` forgets them. Run `trace` again |
| Redpanda SQL login fails | The rpk token expired: `rpk cloud login` |
