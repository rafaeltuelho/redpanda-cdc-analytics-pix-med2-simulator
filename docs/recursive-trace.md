# Why the trace runs one query per hop

The recovery engine traces the scam money with one Redpanda SQL query per hop. This page explains why it can't be one statement, and what that statement would look like on a database that supports it. For the trace itself, see Rastreio in the [walkthrough](engine-walkthrough.md#4-rastreio-follow-the-money). The rules behind it are in the [design doc](../design/pix-med2-demo.md) (§5).

## Redpanda SQL has no `WITH RECURSIVE`

Redpanda SQL has no `WITH RECURSIVE`, so the engine can't ask for the whole trail in one statement. It runs one query per hop, which also makes each ring a visible step on stage. You can confirm that yourself in `make sql`:

```sql
WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT i FROM n;
```

It fails with `syntax error at or near "n"`. A plain `WITH` works.

## What one recursive statement would look like

With `WITH RECURSIVE`, as in PostgreSQL, the whole trail could be one statement. This doesn't run on Redpanda SQL 1.5.3. It's here to show the shape:

```sql
WITH RECURSIVE trail AS (
  -- Anchor: the root transaction
  SELECT 0 AS hop, d.end_to_end_id, d.account_id AS from_acct,
         c.ispb AS to_ispb, c.account_id AS to_acct,
         d.amount_cents, d.entry_type, c.occurred_at AS arrived_at
  FROM default_redpanda_catalog=>pix_ledger d
  JOIN default_redpanda_catalog=>pix_ledger c
    ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
  WHERE d.direction = 'DEBIT' AND d.end_to_end_id = 'E1111…'           -- root E2E ID
  UNION ALL
  -- Recursive step: one hop further from every account reached so far
  SELECT t.hop + 1, d.end_to_end_id, d.account_id,
         c.ispb, c.account_id,
         d.amount_cents, d.entry_type, c.occurred_at
  FROM trail t
  JOIN default_redpanda_catalog=>pix_ledger d
    ON d.ispb = t.to_ispb AND d.account_id = t.to_acct AND d.direction = 'DEBIT'
   AND d.occurred_at >= t.arrived_at
   AND d.occurred_at <  t.arrived_at + INTERVAL '6 hours'              -- HopWindow
   AND d.amount_cents >= 5000                                          -- MinTransactionAmount
   AND d.entry_type IN ('PIX', 'CASH_OUT')
  LEFT JOIN default_redpanda_catalog=>pix_ledger c
    ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
  WHERE t.hop < 5                                                      -- MaxHops
    AND t.to_acct IS NOT NULL                                          -- a cash-out or in-flight edge ends its branch
)
SELECT * FROM trail ORDER BY hop, arrived_at;
```

It finds the same edges in one round trip, but some things are still missing:
- **No FIFO (first in, first out).** Every qualifying debit counts as fully tainted, even after the account's taint has run out. FIFO needs a running total over each account's debits, and PostgreSQL doesn't allow aggregates in the recursive part.
- **No `MaxTransactions`.** The statement can't stop after a total number of transfers.
- **No cycle protection.** If money loops back to an account already in the trail, the trail visits it again. PostgreSQL 14+ has a `CYCLE` clause for this.
- **No steps to show.** It's one opaque statement, while hop by hop shows each ring as it grows.

So even if a later Redpanda SQL release adds recursion, the demo would keep the hop-by-hop trace (see `AGENTS.md`), and the recursive version would be a contrast slide.
