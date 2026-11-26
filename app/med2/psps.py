"""The banks' MED back offices (PSPs: payment service providers).

Everything here writes to a bank's own Postgres, the way that bank's systems would. Nothing
writes to Redpanda directly: CDC carries each change into med_events and pix_ledger, and the
engine (playing DICT) sees it there through Redpanda SQL.
"""

from __future__ import annotations

from .banks import AURORA, BANKS, connect, pix_id
from .config import Settings

HELD = ("BLOCKED", "AGREED")   # NI states whose blocked_cents are still held on the account


def available_cents(s: Settings, ispb: str, account_id: str, except_ni: str = "") -> int:
    """Balance from the ledger minus what other NIs already hold. Balances are never stored."""
    with connect(s, BANKS[ispb]) as conn:
        balance = conn.execute(
            "SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount_cents ELSE -amount_cents END), 0) "
            "FROM ledger_entries WHERE account_id = %s", [account_id]).fetchone()[0]
        held = conn.execute(
            "SELECT COALESCE(SUM(blocked_cents), 0) FROM infraction_reports "
            "WHERE account_id = %s AND status = ANY(%s) AND ni_id <> %s",
            [account_id, list(HELD), except_ni]).fetchone()[0]
    return max(0, int(balance) - int(held))


def receive_and_block(s: Settings, ni_id: str, recovery_id: str, ispb: str, account_id: str,
                      e2e: str, priority: int, amount: int) -> int:
    """The receiving PSP gets the NI and blocks min(available balance, requested amount)."""
    with connect(s, BANKS[ispb]) as conn:
        conn.execute(
            "INSERT INTO infraction_reports (ni_id, recovery_id, end_to_end_id, account_id, priority, "
            "infraction_amount_cents, blocked_cents, status, updated_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, 0, 'RECEIVED', now()) ON CONFLICT (ni_id) DO NOTHING",
            [ni_id, recovery_id, e2e, account_id, priority, amount])
    # Re-running Bloqueio (say, after a stalled pipeline) must not count this NI's own block.
    blocked = min(available_cents(s, ispb, account_id, except_ni=ni_id), amount)
    with connect(s, BANKS[ispb]) as conn:
        conn.execute("UPDATE infraction_reports SET blocked_cents = %s, status = 'BLOCKED', updated_at = now() "
                     "WHERE ni_id = %s", [blocked, ni_id])
    return blocked


def decide(s: Settings, ispb: str, ni_id: str, agree: bool) -> None:
    """Análise: the receiving PSP agrees (fraud confirmed) or disagrees (block released)."""
    with connect(s, BANKS[ispb]) as conn:
        conn.execute(
            "UPDATE infraction_reports SET status = %s, "
            "blocked_cents = CASE WHEN %s THEN blocked_cents ELSE 0 END, updated_at = now() WHERE ni_id = %s",
            ["AGREED" if agree else "DISAGREED", agree, ni_id])


def refund(s: Settings, ispb: str, ni_id: str, account_id: str, victim_account: str, amount: int,
           recovery_id: str, is_root: bool) -> str:
    """Devolução: a new payment from the mule's PSP back to the victim.

    The root's receiver returns the original payment (pacs.004, a 'D' return ID); later
    accounts send a new Pix (pacs.008, an 'E' ID). Both legs carry the recovery ID.
    """
    e2e = pix_id("D" if is_root else "E", ispb)
    cols = ("end_to_end_id, account_id, direction, amount_cents, counterparty_ispb, counterparty_acct, "
            "entry_type, recovery_id, occurred_at")
    with connect(s, BANKS[ispb]) as conn, conn.transaction():
        conn.execute(f"INSERT INTO ledger_entries ({cols}) VALUES (%s, %s, 'DEBIT', %s, %s, %s, 'MED_REFUND', %s, now())",
                     [e2e, account_id, amount, AURORA.ispb, victim_account, recovery_id])
        conn.execute("UPDATE infraction_reports SET status = 'CLOSED', updated_at = now() WHERE ni_id = %s", [ni_id])
    with connect(s, AURORA) as conn:
        conn.execute(f"INSERT INTO ledger_entries ({cols}) VALUES (%s, %s, 'CREDIT', %s, %s, %s, 'MED_REFUND', %s, now())",
                     [e2e, victim_account, amount, ispb, account_id, recovery_id])
    return e2e


def release(s: Settings, ispb: str, ni_id: str) -> None:
    """Conclusão: a block that won't be refunded (disconnected branch) is released."""
    with connect(s, BANKS[ispb]) as conn:
        conn.execute("UPDATE infraction_reports SET status = 'CLOSED', blocked_cents = 0, updated_at = now() "
                     "WHERE ni_id = %s AND status <> 'CLOSED'", [ni_id])


def update_recovery(s: Settings, recovery_id: str, status: str, recovered_cents: int | None = None) -> None:
    """The payer PSP (Aurora) records each stage DICT reports for its funds recovery."""
    with connect(s, AURORA) as conn:
        if recovered_cents is None:
            conn.execute("UPDATE funds_recoveries SET status = %s, updated_at = now() WHERE recovery_id = %s",
                         [status, recovery_id])
        else:
            conn.execute("UPDATE funds_recoveries SET status = %s, recovered_cents = %s, updated_at = now() "
                         "WHERE recovery_id = %s", [status, recovered_cents, recovery_id])
