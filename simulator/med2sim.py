"""MED 2.0 demo simulator.

Plays the role of the Pix settlement layer (SPI): every transfer is written as a DEBIT in
the payer's bank ledger and a CREDIT in the payee's bank ledger, with the same end-to-end ID.
Transfers between two accounts of the same bank (book transfers) write both legs to one
database in one transaction.

Commands:
  seed       create background and scenario accounts in the three banks
  backfill   write N days of backdated history, including the planted mule patterns
  traffic    write live background transfers until interrupted
  scam       play the scripted scam chain in (compressed) real time
  report     open a funds recovery for the latest scam (victim's bank, Aurora)
  status     row counts per bank and replication-slot lag
"""

from __future__ import annotations

import argparse
import math
import os
import random
import string
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import psycopg

# ---------------------------------------------------------------- banks and accounts


@dataclass(frozen=True)
class Bank:
    code: str
    ispb: str
    name: str
    prefix: str


BANKS = {
    "aurora": Bank("aurora", "11111111", "Banco Aurora", "AUR"),
    "vento": Bank("vento", "22222222", "Fintech Vento", "VEN"),
    "cerrado": Bank("cerrado", "33333333", "Banco Cerrado", "CER"),
}
BY_PREFIX = {b.prefix: b for b in BANKS.values()}

# Scripted scenario accounts (see design/pix-med2-demo.md, section 5.2).
VICTIM = "AUR-118204"
M1 = "VEN-000417"  # first mule, 12 days old
M2 = "CER-001982"  # marked in an earlier recovery, 3 weeks ago
M3 = "VEN-003391"  # 9 days old, many inbound transfers from strangers
M4 = "AUR-120577"  # KYC tier 1, cashes out
SHOP = "CER-000088"  # long-lived business account, not prioritized
EMPLOYER = "CER-000101"  # pays the victim's salary
SCENARIO_IDS = {VICTIM, M1, M2, M3, M4, SHOP, EMPLOYER}

FIRST = "Ana Bruno Carla Diego Elisa Fábio Gabriela Heitor Isabela João Larissa Marcos Natália Otávio Paula Rafael Sofia Tiago Vitória Yuri".split()
LAST = "Almeida Barbosa Cardoso Dias Ferreira Gomes Lima Martins Nogueira Oliveira Pereira Ribeiro Rocha Santos Silva Souza Teixeira Vieira".split()

UTC = timezone.utc


def bank_of(account_id: str) -> Bank:
    return BY_PREFIX[account_id.split("-")[0]]


def dsn(bank: Bank) -> str:
    host = os.environ.get("PG_HOST", "localhost")
    port = os.environ.get("PG_PORT", "15432")
    user = os.environ.get("PG_USER", "med")
    pw = os.environ.get("PG_PASSWORD", "med")
    return f"postgresql://{user}:{pw}@{host}:{port}/{bank.code}"


def connect(bank: Bank) -> psycopg.Connection:
    return psycopg.connect(dsn(bank))


def background_ids(bank: Bank, n: int) -> list[str]:
    # Numbers from 200001 up never collide with the scenario accounts.
    return [f"{bank.prefix}-{200000 + i:06d}" for i in range(1, n + 1)]


def e2e_id(ispb: str, ts: datetime, rng: random.Random) -> str:
    """32 chars: 'E' + payer ISPB + yyyyMMddHHmm + 11 alphanumerics (Pix EndToEndId layout)."""
    suffix = "".join(rng.choices(string.ascii_letters + string.digits, k=11))
    return f"E{ispb}{ts.astimezone(UTC):%Y%m%d%H%M}{suffix}"


def cents(reais: float) -> int:
    return int(round(reais * 100))


def brl(c: int) -> str:
    return f"R$ {c / 100:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


# ---------------------------------------------------------------- transfers


@dataclass
class Transfer:
    payer: str
    payee: str  # 'CASH' for a cash-out
    amount_cents: int
    ts: datetime
    entry_type: str = "PIX"
    e2e: str | None = None
    recovery_id: str | None = None
    credit_lag: timedelta = timedelta(0)  # credit leg lands later than the debit (interbank)

    def legs(self, rng: random.Random) -> dict[str, list[tuple]]:
        """Ledger rows per bank code."""
        pb = bank_of(self.payer)
        if self.e2e is None:
            self.e2e = e2e_id(pb.ispb, self.ts, rng) if self.entry_type != "CASH_OUT" else "C" + e2e_id(pb.ispb, self.ts, rng)[1:]
        rows: dict[str, list[tuple]] = {}
        if self.entry_type == "CASH_OUT":
            rows.setdefault(pb.code, []).append(
                (self.e2e, self.payer, "DEBIT", self.amount_cents, pb.ispb, "CASH", "CASH_OUT", None, self.ts))
            return rows
        qb = bank_of(self.payee)
        rows.setdefault(pb.code, []).append(
            (self.e2e, self.payer, "DEBIT", self.amount_cents, qb.ispb, self.payee, self.entry_type, self.recovery_id, self.ts))
        rows.setdefault(qb.code, []).append(
            (self.e2e, self.payee, "CREDIT", self.amount_cents, pb.ispb, self.payer, self.entry_type, self.recovery_id, self.ts + self.credit_lag))
        return rows


LEDGER_COLS = "end_to_end_id, account_id, direction, amount_cents, counterparty_ispb, counterparty_acct, entry_type, recovery_id, occurred_at"


def copy_rows(conns: dict[str, psycopg.Connection], rows_by_bank: dict[str, list[tuple]]) -> None:
    for code, rows in rows_by_bank.items():
        if not rows:
            continue
        with conns[code].cursor() as cur, cur.copy(f"COPY ledger_entries ({LEDGER_COLS}) FROM STDIN") as cp:
            for r in rows:
                cp.write_row(r)
        conns[code].commit()


def insert_rows(conn: psycopg.Connection, rows: list[tuple]) -> None:
    with conn.cursor() as cur:
        cur.executemany(f"INSERT INTO ledger_entries ({LEDGER_COLS}) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)", rows)
    conn.commit()


def post_live(conns: dict[str, psycopg.Connection], t: Transfer, rng: random.Random, leg_delay: float = 0.0) -> None:
    """Write one transfer the way it happens live: payer leg first, payee leg after the SPI settles."""
    legs = t.legs(rng)
    pb = bank_of(t.payer)
    insert_rows(conns[pb.code], [r for r in legs[pb.code] if r[2] == "DEBIT"] + (
        [r for r in legs[pb.code] if r[2] == "CREDIT"] if t.entry_type != "CASH_OUT" and bank_of(t.payee) is pb else []))
    if t.entry_type != "CASH_OUT" and bank_of(t.payee) is not pb:
        if leg_delay:
            time.sleep(leg_delay)
        qb = bank_of(t.payee)
        insert_rows(conns[qb.code], legs[qb.code])


def random_amount(rng: random.Random) -> int:
    # Log-normal around R$ 150, clipped to R$ 5 .. R$ 20.000.
    return max(500, min(2_000_000, int(rng.lognormvariate(math.log(15_000), 1.0))))


def day_time(rng: random.Random, day: datetime) -> datetime:
    # Busier between 9h and 21h (BRT = UTC-3).
    hour = rng.choices(range(24), weights=[1, 1, 1, 1, 1, 1, 2, 4, 6, 8, 9, 9, 10, 9, 9, 9, 9, 8, 8, 7, 6, 4, 2, 1])[0]
    return day.replace(hour=hour, minute=rng.randrange(60), second=rng.randrange(60), microsecond=rng.randrange(10**6)) + timedelta(hours=3)


# ---------------------------------------------------------------- commands


def cmd_seed(args: argparse.Namespace) -> None:
    rng = random.Random(args.seed)
    now = datetime.now(UTC)
    for bank in BANKS.values():
        rows = []
        for acct in background_ids(bank, args.accounts_per_bank):
            opened = now - timedelta(days=rng.randint(30, 8 * 365))
            tier = rng.choices([1, 2, 3], weights=[15, 80, 5])[0]
            rows.append((acct, f"{rng.choice(FIRST)} {rng.choice(LAST)}", f"***.{rng.randint(100, 999)}.***-**", tier, opened))
        rows += [r for r in scenario_accounts(now) if bank_of(r[0]) is bank]
        with connect(bank) as conn, conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO accounts (account_id, holder_name, doc_masked, kyc_tier, opened_at) VALUES (%s,%s,%s,%s,%s) "
                "ON CONFLICT (account_id) DO NOTHING", rows)
            print(f"{bank.name}: {len(rows)} accounts")


def scenario_accounts(now: datetime) -> list[tuple]:
    return [
        (VICTIM, "Ana Ribeiro", "***.204.***-**", 2, now - timedelta(days=6 * 365)),
        (M1, "Lucas Prado", "***.417.***-**", 2, now - timedelta(days=12)),
        (M3, "Rita Moura", "***.391.***-**", 1, now - timedelta(days=9)),
        (M2, "Caio Mendes", "***.982.***-**", 2, now - timedelta(days=75)),
        (SHOP, "EletroSol Comércio Ltda", "**.088.***/0001-**", 3, now - timedelta(days=6 * 365 + 40)),
        (EMPLOYER, "Agro Cerrado S.A.", "**.101.***/0001-**", 3, now - timedelta(days=15 * 365)),
        (M4, "Pedro Alves", "***.577.***-**", 1, now - timedelta(days=40)),
    ]


def cmd_backfill(args: argparse.Namespace) -> None:
    rng = random.Random(args.seed + 1)
    now = datetime.now(UTC)
    conns = {code: connect(b) for code, b in BANKS.items()}
    with conns["aurora"].cursor() as cur:
        cur.execute("SELECT count(*) FROM ledger_entries")
        if cur.fetchone()[0] and not args.force:
            sys.exit("ledger already has rows; use --force to add another backfill")

    pools = {code: background_ids(b, args.accounts_per_bank) for code, b in BANKS.items()}
    everyone = [a for p in pools.values() for a in p]
    start = (now - timedelta(days=args.days)).replace(hour=0, minute=0, second=0, microsecond=0)
    total = 0
    for d in range(args.days):
        day = start + timedelta(days=d)
        batch: dict[str, list[tuple]] = {c: [] for c in BANKS}
        n = int(args.per_day * rng.uniform(0.8, 1.2) * (0.7 if day.weekday() >= 5 else 1.0))
        for _ in range(n):
            ts = day_time(rng, day)
            if ts > now:
                continue
            payer = rng.choice(everyone)
            if rng.random() < 0.03:
                t = Transfer(payer, "CASH", random_amount(rng), ts, entry_type="CASH_OUT")
            else:
                payee = rng.choice(everyone)
                while payee == payer:
                    payee = rng.choice(everyone)
                t = Transfer(payer, payee, random_amount(rng), ts, credit_lag=timedelta(milliseconds=rng.randint(80, 900)))
            for code, rows in t.legs(rng).items():
                batch[code].extend(rows)
            total += 1
        copy_rows(conns, batch)
        print(f"\rday {d + 1}/{args.days}: {total} transfers", end="", flush=True)
    print()

    planted = planted_history(rng, now, everyone)
    batch = {c: [] for c in BANKS}
    for t in planted:
        for code, rows in t.legs(rng).items():
            batch[code].extend(rows)
    copy_rows(conns, batch)
    plant_prior_recovery(conns, rng, now, everyone)
    print(f"planted {len(planted)} scenario transfers and recovery REC-2026-10-0187")
    for c in conns.values():
        c.close()


def planted_history(rng: random.Random, now: datetime, everyone: list[str]) -> list[Transfer]:
    """History that the prioritization step will find in Iceberg."""
    out: list[Transfer] = []
    lag = lambda: timedelta(milliseconds=rng.randint(80, 900))  # noqa: E731
    # Victim: three monthly salaries and everyday spending.
    for m in (3, 2, 1):
        out.append(Transfer(EMPLOYER, VICTIM, cents(6200), now - timedelta(days=30 * m - 2), credit_lag=lag()))
    for _ in range(40):
        out.append(Transfer(VICTIM, rng.choice(everyone), rng.randint(1500, 25000), now - timedelta(days=rng.uniform(1, 85)), credit_lag=lag()))
    # Shop: long-lived business with steady sales from many customers.
    for _ in range(900):
        out.append(Transfer(rng.choice(everyone), SHOP, rng.randint(2000, 90000), now - timedelta(days=rng.uniform(0.5, 89)), credit_lag=lag()))
    # M1: opened 12 days ago, one R$ 200 credit 10 days ago.
    out.append(Transfer(rng.choice(everyone), M1, cents(200), now - timedelta(days=10), credit_lag=lag()))
    # M3: 31 inbound from 27 senders over 9 days, each passed on within minutes.
    senders = rng.sample(everyone, 27)
    for i in range(31):
        ts = now - timedelta(days=rng.uniform(0.5, 8.8))
        amt = rng.randint(30000, 180000)
        out.append(Transfer(senders[i % 27], M3, amt, ts, credit_lag=lag()))
        out.append(Transfer(M3, rng.choice(everyone), amt, ts + timedelta(minutes=rng.uniform(2, 15)), credit_lag=lag()))
    return out


def plant_prior_recovery(conns: dict[str, psycopg.Connection], rng: random.Random, now: datetime, everyone: list[str]) -> None:
    """An earlier scam three weeks ago in which CER-001982 (M2) was marked as a fraudster."""
    ts = now - timedelta(days=21)
    victim = next(a for a in everyone if a.startswith("AUR"))
    root = Transfer(victim, M2, cents(1200), ts, credit_lag=timedelta(milliseconds=300))
    out = Transfer(M2, rng.choice(everyone), cents(1200), ts + timedelta(minutes=6), credit_lag=timedelta(milliseconds=300))
    batch = {c: [] for c in BANKS}
    for t in (root, out):
        for code, rows in t.legs(rng).items():
            batch[code].extend(rows)
    copy_rows(conns, batch)
    with conns["aurora"].cursor() as cur:
        cur.execute(
            "INSERT INTO funds_recoveries (recovery_id, root_e2e_id, victim_account, contested_cents, reason, status, recovered_cents, updated_at) "
            "VALUES ('REC-2026-10-0187', %s, %s, %s, 'FAKE_SUPPORT', 'CLOSED', 0, %s) ON CONFLICT DO NOTHING",
            (root.e2e, victim, root.amount_cents, ts + timedelta(days=8)))
    conns["aurora"].commit()
    with conns["cerrado"].cursor() as cur:
        cur.execute(
            "INSERT INTO infraction_reports (ni_id, recovery_id, end_to_end_id, account_id, priority, infraction_amount_cents, blocked_cents, status, updated_at) "
            "VALUES ('NI-6120', 'REC-2026-10-0187', %s, %s, 1, %s, 0, 'AGREED', %s) ON CONFLICT DO NOTHING",
            (root.e2e, M2, root.amount_cents, ts + timedelta(days=6)))
    conns["cerrado"].commit()


def cmd_traffic(args: argparse.Namespace) -> None:
    rng = random.Random()
    conns = {code: connect(b) for code, b in BANKS.items()}
    everyone = [a for code, b in BANKS.items() for a in background_ids(b, args.accounts_per_bank)]
    print(f"writing ~{args.rate} transfers/s, Ctrl+C to stop")
    n = 0
    try:
        while True:
            payer, payee = rng.sample(everyone, 2)
            delay = rng.uniform(0, 0.05)
            t = Transfer(payer, payee, random_amount(rng), datetime.now(UTC), credit_lag=timedelta(seconds=delay))
            post_live(conns, t, rng, leg_delay=delay)
            n += 1
            if n % 50 == 0:
                print(f"\r{n} transfers", end="", flush=True)
            time.sleep(rng.expovariate(args.rate))
    except KeyboardInterrupt:
        print(f"\nstopped after {n} transfers")


SCAM_CHAIN = [
    # (seconds after previous hop, payer, payee, reais, entry_type)
    (0, VICTIM, M1, 5000, "PIX"),  # root transaction: payment to a fake seller
    (52, M1, M2, 3000, "PIX"),
    (18, M1, M3, 1500, "PIX"),  # book transfer inside Fintech Vento
    (21, M1, SHOP, 450, "PIX"),
    (91, M2, M4, 2500, "PIX"),
    (78, M4, "CASH", 1000, "CASH_OUT"),
]


# Balances the mules start the scam with (design section 5.2): M1 has R$ 200, the others nothing.
# Ana starts on the mockup's balance; the mules on the design's (§5.2).
STAGE_BALANCES = {VICTIM: cents(12480), M1: cents(200), M2: 0, M3: 0, M4: 0}


def set_stage(conns: dict[str, psycopg.Connection], rng: random.Random, accounts_per_bank: int) -> None:
    """Put Ana and the mules back on their starting balances, so every run tells the same story.

    An earlier run moves money (Ana loses R$5,000 and gets part of it back; refunds and blocks
    left behind after a rejected NI), so each account gets one ordinary transfer to or from a
    background account a minute before the scam; Ana's top-up comes from her employer. The
    trace starts when the scam money arrives, so it never sees these transfers.
    """
    everyone = [a for b in BANKS.values() for a in background_ids(b, accounts_per_bank)]
    ts = datetime.now(UTC) - timedelta(minutes=1)
    for acct, target in STAGE_BALANCES.items():
        with conns[bank_of(acct).code].cursor() as cur:
            cur.execute("SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount_cents ELSE -amount_cents END), 0) "
                        "FROM ledger_entries WHERE account_id = %s", (acct,))
            balance = cur.fetchone()[0]
        conns[bank_of(acct).code].commit()
        diff = target - balance
        if diff == 0:
            continue
        other = EMPLOYER if acct == VICTIM and diff > 0 else rng.choice(everyone)
        t = Transfer(other, acct, diff, ts) if diff > 0 else Transfer(acct, other, -diff, ts)
        post_live(conns, t, rng)
        print(f"  stage: {acct} {brl(balance)} -> {brl(target)}")


def cmd_scam(args: argparse.Namespace) -> None:
    rng = random.Random()
    conns = {code: connect(b) for code, b in BANKS.items()}
    set_stage(conns, rng, args.accounts_per_bank)
    print(f"playing the scam chain at {args.speed}x speed")
    root_e2e = None
    for gap, payer, payee, reais, kind in SCAM_CHAIN:
        if gap:
            time.sleep(gap / args.speed)
        t = Transfer(payer, payee, cents(reais), datetime.now(UTC), entry_type=kind,
                     credit_lag=timedelta(seconds=args.leg_delay))
        post_live(conns, t, rng, leg_delay=args.leg_delay)
        root_e2e = root_e2e or t.e2e
        print(f"  {t.ts:%H:%M:%S}  {payer} -> {payee:<10}  {brl(t.amount_cents):>12}  {t.e2e}")
    print(f"root transaction: {root_e2e}")


def cmd_report(args: argparse.Namespace) -> None:
    with connect(BANKS["aurora"]) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT end_to_end_id, amount_cents FROM ledger_entries WHERE account_id = %s AND direction = 'DEBIT' "
            "AND counterparty_acct = %s ORDER BY occurred_at DESC LIMIT 1", (VICTIM, M1))
        row = cur.fetchone()
        if not row:
            sys.exit("no scam found: run `scam` first")
        rec = args.recovery_id or f"REC-{datetime.now(UTC):%Y-%m}-{random.randint(1000, 9999)}"
        cur.execute(
            "INSERT INTO funds_recoveries (recovery_id, root_e2e_id, victim_account, contested_cents, reason, status, updated_at) "
            "VALUES (%s, %s, %s, %s, 'FAKE_SELLER', 'OPEN', now())", (rec, row[0], VICTIM, row[1]))
        print(f"opened {rec} on root {row[0]} ({brl(row[1])})")


def cmd_status(args: argparse.Namespace) -> None:
    print(f"{'bank':<14}{'accounts':>9}{'ledger':>10}{'recoveries':>12}{'NIs':>6}   slot lag")
    for bank in BANKS.values():
        with connect(bank) as conn, conn.cursor() as cur:
            counts = []
            for t in ("accounts", "ledger_entries", "funds_recoveries", "infraction_reports"):
                cur.execute(f"SELECT count(*) FROM {t}")
                counts.append(cur.fetchone()[0])
            cur.execute(
                "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) "
                "FROM pg_replication_slots WHERE database = current_database()")
            slots = ", ".join(f"{s} {'active' if a else 'INACTIVE'} {lag}" for s, a, lag in cur.fetchall()) or "no slot"
        print(f"{bank.name:<14}{counts[0]:>9}{counts[1]:>10}{counts[2]:>12}{counts[3]:>6}   {slots}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seed", type=int, default=42, help="random seed for deterministic data")
    p.add_argument("--accounts-per-bank", type=int, default=2000)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("seed")
    b = sub.add_parser("backfill")
    b.add_argument("--days", type=int, default=90)
    b.add_argument("--per-day", type=int, default=1500, help="background transfers per day (all banks)")
    b.add_argument("--force", action="store_true")
    t = sub.add_parser("traffic")
    t.add_argument("--rate", type=float, default=5.0, help="transfers per second")
    s = sub.add_parser("scam")
    s.add_argument("--speed", type=float, default=10.0, help="time compression for the gaps between hops")
    s.add_argument("--leg-delay", type=float, default=0.3, help="seconds between debit and credit legs across banks")
    r = sub.add_parser("report")
    r.add_argument("--recovery-id")
    sub.add_parser("status")
    args = p.parse_args()
    {"seed": cmd_seed, "backfill": cmd_backfill, "traffic": cmd_traffic, "scam": cmd_scam,
     "report": cmd_report, "status": cmd_status}[args.cmd](args)


if __name__ == "__main__":
    main()
