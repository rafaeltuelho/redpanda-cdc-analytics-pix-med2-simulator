# MED 2.0 explained: the demo scene by scene

This doc explains the story the demo plays, in the order of [engine-walkthrough.md](engine-walkthrough.md), as source material for an animation. Each section is one scene, with what happens, the numbers on screen and an **Animation cue**. For the commands, follow the walkthrough. For the rules, see the [design doc](../design/pix-med2-demo.md).

MED (*Mecanismo Especial de Devolução*) is the Pix Special Return Mechanism. Acronyms are expanded the first time they appear, and the terms are in the [design glossary](../design/pix-med2-demo.md#12-glossary).

## Scene 0. How Pix moves money in real life

> **Unverified:** this scene comes from general knowledge of the BCB (Banco Central do Brasil) manuals, not from the manuals themselves. Check the *Manual de Fluxos do SPI* and the *Manual das Interfaces de Comunicação* before presenting it as fact.

A Pix between two banks has two **legs**, and each bank posts its own:

- the **DEBIT** in the payer's account, at the payer's bank;
- the **CREDIT** in the receiver's account, at the receiver's bank.

Both legs carry the same `EndToEndId` (E2E ID), the unique ID of the payment.

Between the two banks sits **SPI** (*Sistema de Pagamentos Instantâneos*), BCB's settlement system. It never touches a customer's account. It moves money between the banks' accounts at the central bank:

| # | Step | Who | What |
|---|---|---|---|
| 1 | Key lookup | Payer's bank → DICT | Which bank and account does this Pix key belong to? DICT is BCB's directory of Pix keys |
| 2 | Payment order | Payer's bank → SPI | Debits the payer, sends an ISO 20022 `pacs.008` with the E2E ID |
| 3 | Receiving bank check | SPI → receiving bank | Forwards the `pacs.008`; the bank checks the account and answers with a `pacs.002` (accept or reject) |
| 4 | Settlement | SPI | Moves the money from the payer bank's Conta PI to the receiver bank's Conta PI: gross, real time, final |
| 5 | Confirmation | SPI → both banks | Settlement `pacs.002` |
| 6 | Customer credit | Receiving bank | Posts the CREDIT leg in its own ledger, within seconds |

How the pieces fit together:

- **ICOM** (*Interface de Comunicação*) is SPI's HTTPS interface on the RSFN (*Rede do Sistema Financeiro Nacional*), BCB's private financial network. Banks send messages with a POST and **pull** their incoming messages by long polling; SPI doesn't push. Messages are signed XML over mutual TLS.
- **Conta PI** (*Conta Pagamentos Instantâneos*, Instant Payments Account) is one account per **institution** at BCB, not one per person.
  - It holds the bank's own money, an amount the bank chooses and tops up from its reserves account through STR (*Sistema de Transferência de Reservas*, BCB's large-value transfer system). It isn't the sum of its customers' balances.
  - Every Pix moves it in real time. If it runs dry, SPI rejects the bank's outgoing Pix.
- **Customer balances** live only in each bank's own ledger.
- **ISPB** (*Identificador do Sistema de Pagamentos Brasileiro*) is the 8-digit code that identifies each institution. SPI addresses messages by ISPB, and a direct participant's Conta PI is tied to its ISPB.

**What the demo simplifies:** the simulator skips steps 1 to 5 and writes the two legs straight into the two banks' Postgres. MED tracing only needs the legs, joined by the E2E ID. Settlement between Conta PI accounts holds no customer accounts, so it can't be traced anyway.

**Animation cue:** two bank buildings with a customer each and BCB in the middle. A message envelope (`pacs.008`) goes from Bank A to SPI. Bank B pulls it, sends back a ✓ (`pacs.002`), and coins slide between the two banks' Conta PI vaults. Then each bank writes its own ledger line, DEBIT at A and CREDIT at B, with the same E2E ID glowing on both lines.

## Scene 1. The cast and a normal day

Three simulated banks, one Postgres database each:

| Bank | ISPB (fake) | Database |
|---|---|---|
| Banco Aurora | `11111111` | `aurora` |
| Fintech Vento | `22222222` | `vento` |
| Banco Cerrado | `33333333` | `cerrado` |

The people:

| Role | Account | Bank | Opened (at `make data`) | KYC tier | What history says |
|---|---|---|---|---|---|
| Victim | `AUR-118204` | Aurora | 6 years ago | 2 | Salary history |
| Mule M1 | `VEN-000417` | Vento | 12 days ago | 2 | Young account |
| Mule M2 | `CER-001982` | Cerrado | 75 days ago | 2 | Marked in a MED case 3 weeks ago |
| Mule M3 | `VEN-003391` | Vento | 9 days ago | 1 | 31 inbound transfers from 27 strangers |
| Mule M4 | `AUR-120577` | Aurora | 40 days ago | 1 | Basic identity checks only |
| Shop | `CER-000088` | Cerrado | 6 years ago | 3 | Business with a steady sales history |

The KYC (know your customer) tier is a made-up stand-in for how well the bank knows the account holder: 1 basic, 2 full, 3 business.

A normal day is 90 days of background traffic: about 6,000 accounts, about 120,000 transfers and 244,000 ledger rows. Redpanda Connect streams each bank's ledger with CDC (change data capture) into the `pix_ledger` topic. The topic keeps one hour, and Iceberg keeps the whole 90 days. Redpanda SQL reads both in one query.

**The scam is scripted; the detection is computed.** The simulator hardcodes the mule accounts and plants the history that makes them look suspicious. The recovery engine never sees the M1–M4 labels: it finds the accounts by following the money and scores them from history.

**Animation cue:** three swimlanes, one per bank, filling with faint transfer lines over a "90 days" clock. Older lines sink into an Iceberg layer below the topic.

## Scene 2. The scam

The victim pays a fake seller, and the money spreads across the mules within minutes:

| # | Transfer | Amount | Scripted gap | At speed 4 |
|---|---|---|---|---|
| 1 | Victim → M1 (the **root transaction**) | R$5,000 | 0 s | 0 s |
| 2 | M1 → M2 | R$3,000 | 52 s | 13 s |
| 3 | M1 → M3 (a book transfer: both at Vento) | R$1,500 | 18 s | 4.5 s |
| 4 | M1 → shop | R$450 | 21 s | 5.25 s |
| 5 | M2 → M4 | R$2,500 | 91 s | 22.75 s |
| 6 | M4 cash-out | R$1,000 | 78 s | 19.5 s |

`--speed` divides the gaps: speed 4 plays the chain in about 65 s, and `make scam` (speed 10) in about 26 s. Before the chain, the simulator resets the mules to their starting balances (M1 R$200, the others R$0) and Ana to R$12,480, so every run gives the same numbers.

Each transfer writes a DEBIT leg at the payer's bank and a CREDIT leg at the receiver's bank, and CDC brings both into `pix_ledger` seconds later.

**Animation cue:** red money leaves the victim. It splits three ways at M1, then two hops later most of it disappears through a cash-out door.

## Scene 3. Instauração: the victim reports

The victim reports the scam in the Aurora app. Aurora, the payer's PSP (payment service provider), opens a **funds recovery** on the root transaction: a row in Aurora's `funds_recoveries`, which CDC carries to `med_events`. The engine plays DICT and learns about the case only through CDC.

There are two IDs here. Use the right one:

| ID | Looks like | What it identifies |
|---|---|---|
| Recovery ID | `REC-2026-11-…` | The case. The API takes this one |
| Root E2E ID | `E11111111…` | The victim's payment the case contests |

**Animation cue:** a phone with a "Report scam" button. A case card appears in Aurora's database and travels along the CDC pipe to the DICT console.

## Scene 4. Rastreio: follow the money

### Taint: the stolen money's trail

Think of the victim's R$5,000 as dyed red. Inside M1 it mixes with M1's own R$200, so the engine needs a rule for which outgoing money is red. The rule is **FIFO** (first in, first out): what leaves M1 after the red money arrived is red, oldest first, until R$5,000 has left.

| M1 | Red (scam) | Own money | Balance |
|---|---|---|---|
| Starts with | 0 | 200 | 200 |
| Victim pays R$5,000 | **5,000** | 200 | 5,200 |
| Sends R$3,000 to M2 | 2,000 | 200 | 2,200 |
| Sends R$1,500 to M3 | 500 | 200 | 700 |
| Sends R$450 to the shop | **50** | 200 | 250 |

Each edge in the trace carries its **taint**: how much of the transfer is the victim's money. The taint caps what can be asked back from each account later.

### The trace queries: one question per hop

Each query asks Redpanda SQL one thing: **where did the red money go next?** It joins the frontier accounts' DEBIT legs to the matching CREDIT legs by E2E ID, to find who received the money. Those receivers become the next frontier. Redpanda SQL has no `WITH RECURSIVE`, so it's one query per ring of the graph, and each query is a visible step on stage.

| Query | Frontier | Finds | Taint on the edge |
|---|---|---|---|
| Root lookup (hop 0) | — | Victim → M1 R$5,000 | R$5,000 |
| Hop 1 | M1 | → M2 R$3,000, → M3 R$1,500, → shop R$450 | all red |
| Hop 2 | M2, M3, shop | M2 → M4 R$2,500. M3 and the shop send nothing | R$2,500 (R$500 of red stays at M2) |
| Hop 3 | M4 | Cash-out R$1,000 | R$1,000 (R$1,500 of red stays at M4) |

The root lookup finds the victim's payment by its E2E ID and makes M1 the first frontier.

### The four DICT parameters: when to stop

Without limits, the trail would cover the whole economy. MED 2.0 lets the bank set four limits. The engine uses the same four, with defaults in its code ([trace.py](../app/med2/trace.py)) that each API call or CLI run can override:

| Parameter | Plain meaning | Default | Tightened |
|---|---|---|---|
| `MinTransactionAmount` | Ignore transfers smaller than this | R$50 | At R$500, the shop's R$450 drops out |
| `HopWindow` | Only follow money that left within this time of arriving | 6 h | At 10 s (speed 4), M1's first debit is too late: the trail ends at M1, like MED 1.0 |
| `MaxHops` | Stop this many steps after the root | 5 | At 1, only M1's transfers |
| `MaxTransactions` | Stop after this many transfers in total | 20 | Caps the graph's size |

The simulator doesn't know these parameters. Its `--speed` only sets how quickly each mule passes the money on, and that interacts with `HopWindow`: at speed 10, M1's first debit comes 5.2 s after the money arrived, so a 10 s window still follows it.

Each account where the trail ends gets a **stop reason**:

| Stop | Meaning | In the scam |
|---|---|---|
| `at_rest` | Nothing left within `HopWindow` | M3, the shop |
| `cash_out` | The money left Pix | M4 |
| `below_min` | Under `MinTransactionAmount` | — |
| `max_hops` / `max_transactions` | A limit was reached | — |

An **in-flight** edge is a DEBIT with no CREDIT leg in the topic yet, drawn dashed. The trace doesn't follow it until the credit arrives (Scene 9).

**Animation cue:** the graph grows one ring per query, with the query and its latency in a side panel each time. Red share labels ride on each edge ("R$3,000 of R$5,000"), and each leaf gets a stop badge.

## Scene 5. Priorização: who gets an NI

Not every traced account gets an **NI** (*notificação de infração*, infraction notification). For each account on the map, the engine runs two queries over the live topic plus Iceberg:

- **History over 90 days:** inbound transfers, distinct senders and the first time the account was seen.
- **Prior MED marks:** accepted NIs against the account in earlier recoveries.

Then it scores each account ([priority.py](../app/med2/priority.py)):

| Signal | Risk |
|---|---|
| Starting value | 0.1 |
| Account under 30 days / under 90 days old | +0.5 / +0.15 |
| KYC tier 1 | +0.25 |
| Prior MED mark | +0.3 |
| 10 or more distinct senders in 90 days, account under 60 days old | +0.2 |
| Business account (tier 3) at least 2 years old | −0.5 |

Risk is clamped to 0–1, and the score is tainted amount × risk. An account gets an NI if its risk is at least 0.3. The root's receiver always gets NI #1, and the rest follow by score.

On a first run:

| Account | Signals | Risk | NI? |
|---|---|---|---|
| M1 | 12 days old | 0.6 | Yes, #1 (root receiver) |
| M2 | 75 days old, prior mark | 0.55 | Yes |
| M3 | 9 days old, tier 1, many strangers | 1.0 | Yes |
| M4 | 40 days old, tier 1 | 0.5 | Yes |
| Shop | 6-year-old business | 0 | **No**: freezing a legitimate shop costs more than R$450 |

From the second run on, the mules also carry marks from earlier runs. That raises their risk and can change the NI order, but not the amounts.

**Animation cue:** a magnifier passes over each node and pulls up its history cards from the Iceberg layer ("opened 9 days ago", "marked 3 weeks ago"). A risk gauge fills, and the shop turns grey.

## Scene 6. Bloqueio: send NIs, banks block

Redpanda SQL is read-only, so every action is a write into a bank's Postgres. The engine writes each NI into that bank's `infraction_reports`. The bank blocks `min(available balance, amount asked)`, and the engine counts the block as done only when CDC brings the `BLOCKED` status back.

| NI | Asked | Balance left | Blocked |
|---|---|---|---|
| M1 | R$5,000 (the contested amount) | R$250 | **R$250** |
| M2 | R$3,000 (its taint) | R$500 | **R$500** |
| M3 | R$1,500 | R$1,500 | **R$1,500** |
| M4 | R$2,500 | R$1,500 (after the cash-out) | **R$1,500** |
| | | **Total** | **R$3,750** |

NIs leaving an account never ask for more than was asked at that account (a BCB rule).

**Animation cue:** NI envelopes fly from DICT to each bank, and padlocks close on the mule accounts. Each padlock turns cyan only when its CDC confirmation comes back along the pipe.

## Scene 7. Análise: banks accept or reject

Each receiving bank analyses its NI (up to 7 days in real life) and agrees or disagrees. An accepted NI marks the account holder as a fraudster in DICT.

**The connected-branch rule:** an account can be refunded only if every NI on its path from the root was accepted.

| Outcome | What happens | Recovered |
|---|---|---|
| All accept | Every branch stays connected to the root | **R$3,750 (75%)** |
| Cerrado rejects M2's NI | M2's block is released. M4 keeps its fraud mark, but its money came through M2, so its branch is cut off from the root and its block is released too | **R$1,750 (35%)**: M1 R$250 + M3 R$1,500 |

**Animation cue:** a ✓ or ✗ stamp on each NI. On the ✗ at M2, the edge to M4 snaps and M4's padlock opens, while M4 keeps a red "fraud mark" tag.

## Scene 8. Devolução and Conclusão: refunds

DICT asks for refunds **one at a time**: first the root's receiver (M1), then the rest in priority order, each capped at what the victim is still owed.

- M1 returns the original payment with a `pacs.004` (payment return); its refund ID starts with `D`.
- The mules after the root send **new** Pix payments (`pacs.008`) to the victim. They aren't reversals.

Each refund is a pair of ledger legs, a DEBIT at the mule and a CREDIT to the victim at Aurora, arriving through CDC. Then DICT closes the case.

| | Amount | Share of R$5,000 |
|---|---|---|
| **MED 2.0** | R$3,750 | **75%** |
| MED 1.0 (first account only) | R$250 | 5% |
| Lost: cash-out | R$1,000 | |
| Lost: shop (not prioritized) | R$450 | |

**Animation cue:** green coins flow back to the victim's phone in order, and a counter climbs to R$3,750. A faint marker at R$250 shows where MED 1.0 would have stopped.

## Scene 9. Bumps: when a bank's pipeline stops

### A pipeline is down during the scam

Stop Cerrado's CDC pipeline, then play the scam:

- **Vento's DEBIT legs** to M2 and to the shop reach the topic.
- **Cerrado's CREDIT legs** don't. Postgres holds them in Cerrado's replication slot, which `make status` shows as `INACTIVE` and growing.

The two edges into Cerrado are **in flight**, so the trace stalls at the Cerrado boundary. M4 is missing because it's downstream of M2.

```
VEN-000417 -> CER-001982  in_flight
VEN-000417 -> VEN-003391  settled
VEN-000417 -> CER-000088  in_flight
```

Restart the pipeline, and about 15 s later both edges are `settled` and the trail continues through M2 to M4 and the cash-out. Nothing was lost.

### A pipeline is down when the banks block

Prioritize, stop Cerrado, then block:

- Cerrado blocks the money in its own Postgres, but DICT can't see that yet.
- After 60 s, the engine gives up and names the NI that CDC never delivered.
- Restart the pipeline and run block again. It finishes with the same amounts, because re-running a stage is safe.

**Animation cue:** Cerrado's pipe turns grey and its slot swells like a balloon. The edges into Cerrado go dashed and the graph freezes at the border. On restart, the balloon empties into the pipe, the dashes turn solid and the trail grows again.

## The whole loop in one picture

```
simulator (plays SPI) ──► bank Postgres ──CDC──► pix_ledger / med_events ──► Iceberg (90 days)
                               ▲                          │                       │
                               │                          └──── Redpanda SQL ◄────┘
                               │                                (read-only)
                               │                                     │
                               └── NIs, blocks, decisions, refunds ◄─┘ recovery engine (plays DICT)
```

Every read goes through Redpanda SQL, and every action is a write into a bank's Postgres that comes back through CDC. That loop is the point of the demo.
