# Brazil: Power outage compensation (ANEEL)

## The scenario

**The rule.** ANEEL's distribution rules (PRODIST Module 8) set continuity limits on how long and how often customers can be without power. When a distributor exceeds those limits, it has to pay compensation, typically as a credit on the customer's bill. Confirm the per-customer details (DIC, FIC, DMIC limits and calculation) in Module 8, because they shape the SQL.

**The fictional company.** A distributor in São Paulo state running an Outage Management System on Postgres.
- Each outage is a row created when it starts and updated through its lifecycle: crew dispatched, cause identified, partial restoration, closed.
- It joins to tables for substations, feeders and customer units.

**Why a relational database makes sense.** Outage handling is classic transactional work. Many operators update the same records concurrently, and every record relates to network assets and to the customer units it affects.

## Why each piece is needed

**CDC (Redpanda Connect `postgres_cdc`)**
- An outage isn't one event; it's a record that changes many times. The close time determines how many hours customers lost.
- Some outages are later reclassified as emergencies (Interrupção em Situação de Emergência, e.g., a major storm), which removes them from the indicators and changes the compensation owed. Only CDC sees that update happen.

**Iceberg (Iceberg-enabled topics)**
- Compensation depends on totals over a month, a quarter and a year, so you need the full history.
- Regulators and the distributor's analysts query it long after the fact. ANEEL itself publishes this data as Parquet, so Iceberg fits that audience.

**Redpanda SQL**
- The operations center asks: *which customers are close to their monthly limit right now?*
- That means outages still open (live) plus hours already lost earlier in the month (history), in one query.
- The answer tells them where to send crews first to avoid paying compensation. It's about saving money, not just compliance.

## The hard part

Calculating each customer's accumulated outage hours across overlapping outages, and handling reclassification, where an outage closed last week suddenly stops counting.

## Data availability: mostly real

**What's public (ANEEL open data portal, ODbL):**
- *Interrupções de Energia Elétrica nas Redes de Distribuição*: every interruption on the country's distribution networks (except areas served by cooperatives). Yearly files include the customer unit, line and installation, interruption type, and start and end times.
- *Indicadores Coletivos de Continuidade (DEC e FEC)*: limits and actual values, plus the number and value of compensations paid for exceeding the limits. From 2010, updated monthly, by customer-unit group (conjunto, usually one per substation).
- *Ocorrências Emergenciais nas Redes de Distribuição*: emergency incidents, useful for modeling crew response.

**The catch:** records are final outcomes, each with a start and an end. You'd replay them into Postgres as a sequence of updates (opened, crew assigned, closed, sometimes reclassified).

**What you'd invent:** customer units and their bills.

## Local relevance

Power distribution is a large, regulated industry in Brazil and across Latin America, so the scenario is familiar to a local audience.

## Sources

- [ANEEL: Interrupções de Energia Elétrica nas Redes de Distribuição](https://dadosabertos.aneel.gov.br/dataset/interrupcoes-de-energia-eletrica-nas-redes-de-distribuicao)
- [ANEEL: interrupcoes-energia-eletrica-2025 resource](https://dadosabertos.aneel.gov.br/dataset/interrupcoes-de-energia-eletrica-nas-redes-de-distribuicao/resource/1aa6ad85-05b8-4471-9ca4-316566214ba9)
- [ANEEL: Indicadores Coletivos de Continuidade (DEC e FEC)](https://dadosabertos.aneel.gov.br/dataset/indicadores-coletivos-de-continuidade-dec-e-fec)
- [Enel RJ ISE report (example of emergency reclassification)](https://enel.com.br/content/dam/enel-br/informativos_regulatórios_rio/relatórios-de-expurgos-dos-indicadores-de-qualidade/2024/Relatório%20de%20Interrupção%20em%20Situação%20de%20Emergência%20-%20ISE%2024%20-%2012_2024%20-%20RJ.pdf)
