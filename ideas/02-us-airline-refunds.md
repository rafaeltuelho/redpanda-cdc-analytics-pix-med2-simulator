# US: Automatic airline refunds (DOT rule)

## The scenario

**The rule.** Under the US DOT's automatic refund rule (14 CFR Part 260), US airlines must give cash refunds for significantly delayed or canceled flights, even if the passenger doesn't ask, when the passenger doesn't accept rebooking or other compensation.
- A "significant change" is a delay of more than 3 hours domestic or 6 hours international. Changing the departure or arrival airport, or adding a connection, also counts.
- Refunds are due within 7 business days for credit card purchases and 20 calendar days for other payment methods.
- Status as of March 2026: in effect, partly codified in federal statute (FAA Reauthorization Act of 2024), and partly under DOT reconsideration.

**The fictional company.** A regional US airline running flight operations on Postgres.
- Tables like `flights` (scheduled and estimated times, airports, flight number, status) and `bookings`.
- Ops staff update these rows all day.
- The refunds team has to find every passenger who is owed money and prove the payment went out on time.

## Why each piece is needed

**CDC (Redpanda Connect `postgres_cdc`)**
- A refund is triggered by a *change* to a flight: an estimated departure slipping past 3 hours, an airport swap, or a cancellation. The current row doesn't say what the flight looked like when the ticket was bought.
- Exact changes matter. Under the 2024 rule, a flight given a different number than the one at purchase is treated as canceled (DOT paused enforcement of that piece through June 30, 2026). A single `UPDATE` to a flight number can create an obligation.

**Iceberg (Iceberg-enabled topics)**
- The airline needs a record of every change to defend itself in DOT complaints and audits long after the flight.
- Finance wants to query it from their own tools.

**Redpanda SQL**
- A flight that's 2h50m late right now is in the live data; the original schedule and the refund deadline come from older history.
- The refunds team needs both in one query, today, and again 7 business days later.

## The hard part

Defining "significantly changed" in SQL against an event log, especially delays that cross the threshold gradually across many updates.

## Data availability: half real

**What's public:** the US Bureau of Transportation Statistics (BTS) Reporting Carrier On-Time Performance database (1987 to present).
- Scheduled and actual departure and arrival times, canceled and diverted flights, taxi times, causes of delay and cancellation, distance.
- Individual flight data via the TranStats Download function. Some fields, like tail number and flight number, are only available there.
- One month of data per download.

**The catch:** BTS gives each flight's *final outcome*, not the sequence of changes during the day. A flight shows up as "departed 3h40m late", not as "estimate moved to +1h, then +2h30, then +3h40". You'd replay real flights into Postgres as a stream of updates.

**What you'd invent:** bookings, passengers, payment methods and refunds.

## Sources

- [Automatic refund rule in effect (WTOL)](https://wtol.com/article/news/verify/new-dot-rules-airlines-automatic-refunds-delayed-canceled-flights/536-91d35b1b-82e3-4694-b844-e6dc59ab6106)
- [Airline refund rules explained (Frommer's)](https://www.frommers.com/blogs/passportable/blog_posts/new-airline-refund-rules-just-went-into-effect-what-you-re-owed-for-canceled-flights)
- [DOT consumer protection rulemaking status, March 2026 (DWU Consulting)](https://dwuconsulting.com/dwu-ai/dot-consumer-protection-rulemaking)
- [BTS Airline On-Time Performance Data](https://transtats.bts.gov/DatabaseInfo.asp?QO_VQ=EFD)
- [How to access Airline On-Time Statistics (DOT Library)](https://transportation.libanswers.com/faq/154783)
