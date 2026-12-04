# Demo walkthrough: the web console

A rehearsal script for presenting the MED 2.0 (*Mecanismo Especial de Devolução*, Special Return Mechanism) story in the web console, from opening the page to the closed recovery. Each step lists what to **do**, what to **watch for**, and what to **say**. The lines to say are a starting point; put them in your own words once you know the flow.

It takes about 15 minutes with the Redpanda SQL detour, or 10 without it. For what happens under the hood at each stage, see [engine-walkthrough.md](engine-walkthrough.md). For the story behind the numbers, see [med2-explained.md](med2-explained.md).

## Before the audience arrives

1. **Stack up:** the bank Postgres containers and CDC pipelines are running (`make status`), and the BYOC cluster is reachable.
2. **Console up:** stop any older API on port 8000, then run:

   ```bash
   make ui
   ```

   Open http://localhost:8000 and go full screen. For a Portuguese-speaking audience, click **PT** in the header or open http://localhost:8000/?lang=pt-BR; the browser remembers the choice.
3. **Clean slate:** if the console opens on a finished recovery, press **New run**.
4. **SQL terminal:** in a second window, open a psql session on Redpanda SQL and keep it beside the browser:

   ```bash
   make sql
   ```

5. **Athena (optional):** open the Athena query editor in the AWS console, in the cluster's region, with a workgroup that has a query results location. Select the `AwsDataCatalog` data source and the cluster's Iceberg namespace as the database (`ICEBERG_NAMESPACE`, `med2` here).
6. **Dry run:** play the whole flow once. Each run leaves an NI (infraction notification) behind as a prior MED mark, so it never hurts the story. Restarting the API forgets the open case but not the data.

**Keys:** → or Space for the next step, `B` the App panel (Ana's app and the bank analysts; hidden at first), `F` the data-flow drawer, `Q` the SQL inspector, `C` the CDC event ticker (hidden at first), `A` the Architecture tab, `P` its Components panel (hidden at first; on that tab the **Components** button takes the place of **Flow**).

**The numbers to land:** Ana loses R$5,000. MED 2.0 recovers **R$3,750 (75%)**; MED 1.0 would have stopped at the first account with **R$250 (5%)**. If Cerrado rejects its NI, the recovery drops to **R$1,750 (35%)**.

---
## Step 1 · A normal day

**Opening**
> What you see in this screen is just dashboard that simulates the whole system with a scammed transaction flow (played step-by-step). It's not a real Application!
>
> Here you can see the middle panel showing:
> * three banks with its own accounts (the little dots in each lane) transacting money transfers and payments in real time, as you see this flashy arcs fading every 2 secs.
> * every PIX transaction flows into the Central Bank settlement system. Here in our demo we use Redpanda Connect CDC which listen to every change in the Bank's transactional Database. 
>
>  -> open the CDC panel and the Architecture view


**Do**
- Click the **traffic** chip in the header so it reads **traffic on**. The simulator sends about 2 Pix transfers per second between the three banks.
- Press `B` to show the App panel on the left: Ana's app, and the bank analysts' tab. Keep it open for the rest of the story; the steps below use its buttons.
- Press `C` to show the CDC ticker. It scrolls, so you can go back to an earlier record.
- Press `A` for the Architecture tab, let the particles run for a few seconds, then press `A` again to come back. The shaded areas show who runs what: the ledgers and Connect pipelines are each bank's own infrastructure, and the topics, Iceberg and Redpanda SQL play the shared layer that BCB (Banco Central do Brasil) runs: DICT (Diretório de Identificadores de Contas Transacionais, the account directory that hosts MED) and SPI (Sistema de Pagamentos Instantâneos, the Pix settlement system). Press `P` there if you want the component cards beside the diagram.

**Watch for**
- CDC (change data capture) records scrolling in the ticker at the bottom, and the **CDC events / s** counter.
- Faint arcs in the money trail, one per transfer. 
- Ana's phone on the left: her balance and latest entries, read from Redpanda SQL. Below them, a sponsored post from "Loja EletroTop" offers a phone for R$5.000, half price: the bait. After a full run it reads R$11.230: each scam first resets her to R$12.480, she pays R$5.000 and gets R$3.750 back.

**Say**
> "Three Brazilian banks, each with its own Postgres ledger. Redpanda Connect streams every ledger row into one topic as it's written. The topic keeps one hour; everything older lives in Iceberg on S3, 90 days of it. Ana's balance on this phone isn't stored anywhere. It's derived from the ledger, in SQL."

### Detour: one query over live data and history

Switch to the psql window and run:

```sql
-- Latest PIX transactions 
SELECT * 
FROM default_redpanda_catalog=>pix_ledger
WHERE entry_type = 'PIX'
  AND occurred_at >= NOW() - INTERVAL '1 day'
ORDER BY occurred_at DESC;
```

If the traffic badge is on you should see bridge data from live topics and Iceberg tables

```sql
-- Ana's balance, derived from every ledger row she has, the way her phone shows it:

SELECT SUM(CASE WHEN direction = 'CREDIT' THEN amount_cents ELSE -amount_cents END) / 100.0 AS balance_brl,
       COUNT(*)         AS ledger_rows,
       MIN(occurred_at) AS first_entry,
       MAX(occurred_at) AS last_entry
FROM default_redpanda_catalog=>pix_ledger
WHERE ispb = '11111111' AND account_id = 'AUR-118204';
```

On 1 Dec 2026 it returned R$11,230 from 94 rows reaching back to 3 Sep. Run it again after the recovery: still R$11,230, with the scam's rows added.

> "There's no balance column anywhere. This is a sum over three months of Ana's ledger, the old rows in Iceberg and the new ones in the topic. It's the same query her phone runs."

The last two days of Pix, one row per day. Days are in UTC, and the first one is partial because the window is the last 48 hours. Today's row grows while traffic runs:

```sql
SELECT DATE_TRUNC('day', occurred_at) AS pix_day,
       COUNT(*)                AS pix,
       SUM(amount_cents) / 100 AS brl,
       MIN(occurred_at)        AS oldest,
       MAX(occurred_at)        AS newest
FROM default_redpanda_catalog=>pix_ledger
WHERE direction = 'DEBIT' AND entry_type = 'PIX'
  AND occurred_at >= NOW() - INTERVAL '2 days'
GROUP BY 1
ORDER BY 1;
```

> "Yesterday comes from Iceberg, the last few seconds from the topic, and today's row is both. Same table, same query."

The accounts receiving money in the last 10 minutes, next to their history from before the last hour. It's a velocity check, the same shape the prioritization uses:

```sql
WITH live AS (
  SELECT ispb, account_id, COUNT(*) AS pix_now, SUM(amount_cents) / 100 AS brl_now
  FROM default_redpanda_catalog=>pix_ledger
  WHERE direction = 'CREDIT' AND occurred_at >= NOW() - INTERVAL '10 minutes'
  GROUP BY ispb, account_id
), hist AS (
  SELECT ispb, account_id, COUNT(*) AS pix_90d,
         ROUND(AVG(amount_cents) / 100.0, 2) AS avg_brl_90d, MIN(occurred_at) AS first_seen
  FROM default_redpanda_catalog=>pix_ledger
  WHERE direction = 'CREDIT' AND occurred_at < NOW() - INTERVAL '1 hour'
  GROUP BY ispb, account_id
)
SELECT l.account_id, l.pix_now, l.brl_now, h.pix_90d, h.avg_brl_90d, h.first_seen
FROM live l
LEFT JOIN hist h ON h.ispb = l.ispb AND h.account_id = l.account_id
ORDER BY l.brl_now DESC
LIMIT 10;
```

> "This account received R$6,300 in the last ten minutes. Over the past three months, its average Pix was R$280. The live part comes from the topic and the history from Iceberg, in one join."

**The same history outside Redpanda SQL:** the Iceberg tables live in AWS Glue, so any Iceberg engine can read them. In Athena, Ana's Pix in the last 24 hours:

```sql
SELECT *
FROM "AwsDataCatalog"."med2"."pix_ledger"
WHERE ispb = '11111111'
  AND account_id = 'AUR-118204'
  AND entry_type = 'PIX'
  AND occurred_at >= NOW() - INTERVAL '24' HOUR;
```

Athena speaks Trino SQL, so the interval is `INTERVAL '24' HOUR`, not `INTERVAL '24 hours'`. Replace `med2` with your namespace. Athena reads only what Redpanda has committed to Iceberg, about a minute behind the topic (`iceberg_target_lag_ms`), so it never shows the live rows. If Ana has had no Pix in the last 24 hours, it returns nothing; run it after the scam, or widen the window.

> "Same table, read by Athena straight from S3. The data is open Iceberg, so an auditor or a data team can use their own engine. What Athena doesn't have is the last minute: for that you need Redpanda SQL, which reads the topic too."

Don't name a column `day`: it's a reserved word in Redpanda SQL.

*How the split works:* Redpanda SQL doesn't say where a row came from, so the query labels rows by age against the topic's 1 h retention. A row older than that can only come from Iceberg (design §10.2).

*Table names:* they carry the cluster's `TOPIC_PREFIX`. With `TOPIC_PREFIX=dev_`, the table is `default_redpanda_catalog=>dev_pix_ledger`.

---

## Step 2 · The scam

**Do:** press →, or tap **Buy with Pix** on the Loja EletroTop sponsored post in Ana's feed. The scripted scam plays at 10× speed for about 30 seconds. Let it finish before you move on.

**Watch for:** Ana's phone shows **Pix sent, R$5.000** to "Loja EletroTop" at Vento. Each hop appears in the money trail as the simulator writes it: M1 splits the money three ways, M2 forwards to M4, and M4 takes R$1,000 out in cash.

**Say**
> "Ana pays R$5,000 for a phone that doesn't exist. Within minutes, the money moves through mule accounts in all three banks. Each move is a normal Pix, and each bank only sees its own piece."

---

## Step 3 · Instauração (opening the case)

**Do:** click **Report a scam (MED)** in Ana's app (or press →). The button wakes up once the scam has finished. The console waits until the recovery comes back through CDC, usually a few seconds. The SQL inspector opens by itself with the engine's first query of the run; close it with `Q` if you want the room, and it stays closed until the next run. While it is open, scroll the money trail sideways (mouse wheel or trackpad) to see the accounts under it.

**Watch for:** the phone switches to **Funds recovery opened** with a `REC-…` ID, the same ID appears in the scoreboard's header (one click selects it, ready to copy into a query), the stage tracker lights up **Opening** (Instauração), and the scoreboard shows **contested R$5.000**.

**Say**
> "Ana reports the scam in her bank's app. Aurora writes a funds recovery to its own Postgres, nothing more. CDC carries it to Redpanda, and that's what starts the case. Every action from here on works the same way: write to the bank, and let the stream bring it back."

---

## Step 4 · Rastreio (tracing the money)

**Do**
- Press →. The trail draws hop by hop.
- In the SQL inspector (press `Q` if you closed it): one query per hop, each with its latency.
- *Optional:* click **copy** on a hop's card and paste it into the psql window. It returns the same rows the console drew.
- *Optional:* set **MaxHops** to 1 and click **Re-run trace with these parameters**. The trace stops after M1's three transfers. Set it back to 5 and re-run.

**Watch for**
- Red edges carry tainted money. An edge that carries only part of it is labelled "R$x of R$y", and each account shows how much tainted money it still holds.
- Each leaf shows why it stops: at rest, cash-out or max hops.
- The R$1,000 cash-out at M4 is a dead end.

**Say**
> "MED 1.0 stopped at the first account. MED 2.0 follows the money hop by hop, with the Central Bank's parameters: minimum amount, time window, number of hops. Each hop is one SQL query over all three banks' ledgers, live and history together. Open the inspector and you can read every one."

*If asked why not a recursive query:* Redpanda SQL doesn't support `WITH RECURSIVE`, and one query per hop is also easier to explain on stage.

---

## Step 5 · Priorização & Bloqueio (ranking and blocking)

**Do**
- Press →. The left column switches to the banks' MED back offices.
- Hover over M2 (`CER-001982`) and the shop (`CER-000088`) to show their scores and reasons.

**Watch for**
- History badges on the trail: M1's account is 12 days old, **M2 was marked in a MED case 3 weeks ago**, M3 has 31 inbound transfers from 27 senders, and M4 is KYC (know your customer) tier 1.
- The shop is greyed out: a six-year-old business account with steady history, so it isn't prioritized.
- NIs arrive one by one in each bank's inbox and turn **BLOCKED** when CDC confirms the block. The scoreboard's **blocked** total climbs.

**Say**
> "Not every account on the trail is a mule. Ninety days of history from Iceberg ranks them. M2 was already caught in a fraud case three weeks ago, a fact that left the topic long ago. The shop is a real business, so we leave it alone. Then the engine sends an infraction notification to each bank, and each bank blocks the funds in its own system. We only count a block once CDC brings it back."

### Detour: M2's history

To prove where the "3 weeks ago" badge comes from, run in psql:

```sql
SELECT recovery_id, ni_id, updated_at,
       infraction_amount_cents / 100 AS brl,
       CASE WHEN (redpanda)."timestamp" < NOW() - INTERVAL '1 hour'
            THEN 'Iceberg' ELSE 'topic' END AS source
FROM default_redpanda_catalog=>med_events
WHERE source_table = 'infraction_reports'
  AND status = 'AGREED'
  AND account_id = 'CER-001982'
ORDER BY updated_at;
```

The first row is the seeded case from mid-November (`REC-2026-10-0187`, R$1,200), read from Iceberg. Every rehearsal run adds a row after it, which is fine: they are earlier marks too.

---

## Step 6 · Análise (the banks decide)

**Do:** choose one path.
- **Main path:** leave every NI on **Agree** and click **Send decisions (all agree)**.
- **Rule demo:** click **Reject** on Cerrado's NI for `CER-001982`, then **Send decisions (1 rejected)**.

Then press → once more to move on.

**Watch for:** each NI turns **AGREED** or **DISAGREED**. After a reject, M4's NI shows *branch disconnected from the root: no refund*.

**Say**
> "Each receiving bank has seven days to agree or disagree. The rule that matters: money can only come back along a chain connected to the root. If Cerrado disagrees about M2, M4's branch is cut off, even though M4 is still a mule."

---

## Step 7 · Devolução & Conclusão (refunds and closing)

**Do:** press →. Refunds land one at a time.

**Watch for**
- Green edges on the trail, and each **MED refund** credit on Ana's phone (**Devolução MED** in Portuguese).
- The scoreboard counts up to **R$3.750 recovered (75%)** against the **MED 1.0** marker at **R$250 (5%)**. After a reject: **R$1.750 (35%)**.
- The phone ends on a green **Recovery closed · Home** button. Click it to go back to the app's home: Ana's balance reads **R$11.230**, with the refunds at the top of her recent entries.

**Say**
> "Each refund is a new Pix back to Ana: the first account first, then by priority, never more than she's still owed. Three thousand seven hundred and fifty reais back, against two hundred and fifty under the old rules. The R$1,000 cash-out and the R$450 at a real shop are the only losses. And every step you saw was a write to a bank's Postgres coming back through Redpanda."

---

## If something goes wrong

| Symptom | Fix |
|---|---|
| The page shows an old, finished case | Press **New run** |
| A step hangs on a "waiting for CDC" message | Check `make status`; a stopped pipeline resumes from its replication slot without losing rows |
| The page is blank or `/api` returns 404 | The API on :8000 runs old code or isn't the console's: stop it and run `make ui` |
| You pressed **New run** after step 5 without finishing | The old recovery's blocks still hold the mules' money, so the next run recovers about R$0. Finish a recovery once it has blocked funds |
| The ticker is missing | It's hidden: press `C` or click **CDC** |
| The ticker is quiet | The **traffic** chip is off; click it |
| psql can't find the table | Check the `TOPIC_PREFIX` the cluster was set up with |

## Closing line

> "Three banks, no shared database, nothing batched overnight. Change data capture into Redpanda, history in Iceberg, and SQL over both in one query. That's what lets MED 2.0 follow the money while it's still moving."
