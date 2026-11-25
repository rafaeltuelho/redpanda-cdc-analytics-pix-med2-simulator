# Brazil: Pix fraud fund tracing (MED 2.0)

## The scenario

**The rule.** Since 2 February 2026, every institution that offers Pix (banks, fintechs, payment institutions: payment service providers, or PSPs, from *prestadores de serviços de pagamento*) must adopt MED 2.0, the new version of MED (*Mecanismo Especial de Devolução*, the Special Return Mechanism) of the Banco Central do Brasil (BCB), created by Resolução BCB nº 493/2025.
- Adoption was optional from 23 November 2025. BCB waived penalty proceedings for not implementing it until 10 May 2026 (Voto 7/2026–BCB).
- MED already allowed blocking and returning funds when there is well-founded suspicion of fraud (fake support agents, tampered QR (quick response) codes, nonexistent sellers), but only at the first receiving account.
- MED 2.0 adds tracing money across multiple transfers, even when it's split across many accounts in a row, which is common in fraud schemes.
- Deadlines: each receiving institution has up to 7 days to analyse the infraction notification; the victim's institution then has 72 hours to start refunds; each receiving institution has 6 hours to execute its refund, and refunds go out one at a time.
- Pix stays instant and, as a rule, irreversible; MED applies only on well-founded suspicion of fraud (or an operational failure).

**The fictional company.** A Brazilian digital bank whose core ledger runs on Postgres.
- When a customer reports a scam, the fraud team needs to follow the money from the scammer's account to wherever it went next, and block what's left at each step.

## Why each piece is needed

**CDC, change data capture (Redpanda Connect `postgres_cdc`)**
- The ledger is the source of truth and can't take heavy analytic queries during business hours.
- CDC also catches what happens *after* the report, like a block being placed or a balance moving.

**Iceberg (Iceberg-enabled topics)**
- Fraud investigations and regulatory reviews look back months.
- Data science teams train fraud models on the same history.

**Redpanda SQL**
- The scammer moved money 4 minutes ago (live) to an account that received other suspicious transfers last month (history). The trace needs both, fast.

## The hard part

Tracing funds means following a chain of transfers, hop by hop, until the money stops moving. You'll have to find out whether Redpanda SQL can express that (for example with recursive queries) or whether you need another approach. That's a real bump, and a good one to write up.

## Realism notes

**Ledger technology.** Relational databases are common for bank ledgers, but Postgres as a large bank's core ledger is less common.
- Large traditional banks (Itaú, Bradesco, Banco do Brasil): mainframe cores, often IBM Db2 (relational), plus older stores like IMS (Information Management System) and VSAM (Virtual Storage Access Method).
- Packaged core-banking software: usually Oracle, SQL Server or Db2.
- Digital banks: varies (Nubank is known for Datomic; others use Postgres or distributed databases).
- Fintechs and payment institutions: Postgres and MySQL are very common.

Postgres is credible if the fictional company is a mid-size digital bank or a payment institution. MED 2.0 applies to all Pix participants. For a large-bank story, say the real source would be Db2 or Oracle and Postgres is the stand-in (check which CDC inputs Redpanda Connect supports first).

**Visibility.** A single bank only sees hops inside its own accounts. When money leaves to another institution, it goes through the Central Bank's Pix infrastructure, and MED 2.0 coordinates tracing across institutions.

## Simulating hops across institutions

**The key idea.** Each bank keeps its own ledger. A Pix transfer between two institutions leaves two entries: a debit in the sender's ledger and a credit in the receiver's ledger. Both record the Pix **end-to-end ID**, which ties them together.

**Simplest setup.** A few small Postgres databases, one per institution, same schema. A simulator script plays the Pix infrastructure and writes each transfer's debit and credit into the right databases with the same end-to-end ID.

```
                  Simulator (plays the Central Bank's Pix infrastructure)
                  writes the same end-to-end ID on both sides
                 /                  |                   \
        Bank A (Postgres)    Fintech B (Postgres)    Bank C (Postgres)
              |                     |                      |
         CDC pipeline          CDC pipeline           CDC pipeline
              |                     |                      |
        topic: bank_a.tx     topic: fintech_b.tx     topic: bank_c.tx
              \                     |                      /
               +------- Redpanda SQL: join on end-to-end ID -----+
                         follow the money hop by hop
```

**Example scam chain.**
1. Victim at Bank A sends R$5,000 to a mule account at Fintech B.
2. Two minutes later, the mule splits it: R$3,000 to Bank C, R$2,000 to another account inside Fintech B.
3. Bank C's account moves R$2,500 onward again.

Each hop is a pair of rows in two databases, linked by the end-to-end ID.

**Choose a framing.** No single bank sees all databases in real life, so the demo must say whose view it represents.

| Framing | What Redpanda SQL represents | Trade-off |
|---|---|---|
| The coordinator's view | The MED 2.0 tracing layer across institutions | Simplest to build; say "we're playing the role the Central Bank coordinates" |
| One bank's view, with notifications | Only one bank's data, plus incoming MED requests from other institutions as events | More realistic; each bank traces locally and hands off the next hop, so the chain emerges step by step |

**Bumps to expect (write them up as you go).**
- **Timing:** debit and credit land in different databases at slightly different moments. What if the query runs between them?
- **Partial chains:** one bank's pipeline is slow or restarted, so a hop is missing. How does the trace behave?
- **Splitting:** one transfer in, several out. Which outgoing transfers belong to the fraud?
- **Depth:** when does the trace stop?

## Data availability: synthetic, calibrated with real totals

**What's public:** the Central Bank's open data portal has a "Pix fraud statistics (MED)" resource.
- Volumes and amounts of Pix transactions contested through MED for suspected fraud.
- Published 30 days after each month ends.
- API (application programming interface, Olinda OData: Open Data Protocol) in JSON (JavaScript Object Notation), XML (Extensible Markup Language) or CSV (comma-separated values), under the Open Data Commons Open Database License (ODbL).

**The catch:** only monthly totals. Individual Pix transfers are protected by banking secrecy and the LGPD (*Lei Geral de Proteção de Dados*, Brazil's general data protection law), so there's no public transaction-level data.

**What you'd invent:** accounts, transfers and fraud chains (money split across several accounts in a row). Use the official totals to keep volumes and amounts realistic.

PaySim (Kaggle) is a well-known public synthetic mobile-money fraud dataset, but it isn't Pix and doesn't model multi-hop chains. Expect to write your own generator.

## Sources

- [MED 2.0 mandatory for all Pix platforms (InfoMoney)](https://www.infomoney.com.br/minhas-financas/med-2-0-passa-a-ser-obrigatorio-em-todas-as-plataformas-que-oferecem-pix/)
- [Pix now traced (Money Times)](https://www.moneytimes.com.br/pix-agora-e-rastreado-nova-ferramenta-obrigatoria-passa-a-valer-hoje-e-segue-o-caminho-do-dinheiro-otrp/)
- [BCB open data: Estatísticas de Fraude no Pix (MED)](https://dadosabertos.bcb.gov.br/dataset/pix/resource/7eb5efdd-d4dd-47da-a74a-d93ce68ea185)
