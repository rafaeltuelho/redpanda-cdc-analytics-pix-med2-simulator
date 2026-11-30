"""Priorização: pick which traced accounts get an infraction notification (NI).

INTERACTIVE mode lets the payer PSP use its own algorithm. Ours: score = tainted amount x risk,
with risk read from 90 days of history (mostly Iceberg by now) and earlier MED cases.
Rules are in design/pix-med2-demo.md section 5.1.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from .rpsql import RedpandaSQL
from .trace import Trace

RISK_THRESHOLD = 0.3


@dataclass
class Score:
    key: str
    account_id: str
    ispb: str
    taint_in: int
    risk: float
    score: int                 # centavos x risk, rounded
    prioritized: bool
    priority: int = 0          # 1 = first; 0 = no NI
    reasons: list[str] = field(default_factory=list)
    signals: dict = field(default_factory=dict)

    def dict(self) -> dict:
        return asdict(self)


def prioritize(sql: RedpandaSQL, recovery_id: str, trace: Trace) -> list[Score]:
    accounts = [n for n in trace.nodes.values() if n.kind == "account" and n.taint_in > 0]
    if not accounts:
        return []
    ids = [n.account_id for n in accounts]

    history = sql.query("History: 90 days of money in, per traced account", f"""
        SELECT ispb, account_id,
               COUNT(*)                          AS inbound_90d,
               COUNT(DISTINCT counterparty_acct) AS senders_90d,
               MIN(occurred_at)                  AS first_seen
        FROM {sql.ledger}
        WHERE direction = 'CREDIT' AND entry_type = 'PIX'
          AND occurred_at >= NOW() - INTERVAL '90 days'
          AND account_id = ANY(%s)
        GROUP BY ispb, account_id""", [ids])
    marks = sql.query("Prior fraud marks: accepted NIs in earlier recoveries", f"""
        SELECT ispb, account_id,
               COUNT(DISTINCT ni_id) AS prior_marks,
               MAX(updated_at)       AS last_mark
        FROM {sql.med_events}
        WHERE source_table = 'infraction_reports' AND status = 'AGREED'
          AND recovery_id <> %s
          AND account_id = ANY(%s)
        GROUP BY ispb, account_id""", [recovery_id, ids])
    hist = {(r["ispb"], r["account_id"]): r for r in history}
    mark = {(r["ispb"], r["account_id"]): r for r in marks}

    now = datetime.now(timezone.utc)
    root_key = trace.root_receiver.key
    scores = []
    for n in accounts:
        h = hist.get((n.ispb, n.account_id), {})
        m = mark.get((n.ispb, n.account_id), {})
        age = (now - n.opened_at).days if n.opened_at else None
        inbound, senders = h.get("inbound_90d", 0), h.get("senders_90d", 0)
        prior = m.get("prior_marks", 0)
        mark_days = (now - m["last_mark"]).days if prior else None

        risk, reasons = 0.1, []
        if age is not None and age < 30:
            risk += 0.5
            reasons.append(f"account opened {age} days ago")
        elif age is not None and age < 90:
            risk += 0.15
            reasons.append(f"account {age} days old")
        if n.kyc_tier == 1:
            risk += 0.25
            reasons.append("KYC tier 1 (basic)")
        if prior:
            days = mark_days
            when = "today" if days == 0 else f"{days} day{'s' if days > 1 else ''} ago"
            risk += 0.3
            reasons.append(f"marked as fraudster in {prior} earlier MED case{'s' if prior > 1 else ''}, last {when}")
        if age is not None and age < 60 and senders >= 10:
            risk += 0.2
            reasons.append(f"{inbound} transfers in from {senders} different senders in {age} days")
        if n.kyc_tier == 3 and age is not None and age >= 730:
            risk -= 0.5
            reasons.append(f"business account, {age // 365} years old, steady history "
                           f"({inbound} payments in 90 days)")
        risk = round(max(0.0, min(1.0, risk)), 2)
        is_root = n.key == root_key
        if is_root:
            reasons.insert(0, "received the root transaction")
        scores.append(Score(
            key=n.key, account_id=n.account_id, ispb=n.ispb, taint_in=n.taint_in, risk=risk,
            score=round(n.taint_in * risk), prioritized=is_root or risk >= RISK_THRESHOLD,
            reasons=reasons,
            signals={"age_days": age, "kyc_tier": n.kyc_tier, "inbound_90d": inbound,
                     "senders_90d": senders, "prior_marks": prior, "last_mark_days": mark_days}))

    # The root receiver always goes first; then by score.
    ranked = sorted((s for s in scores if s.prioritized), key=lambda s: (s.key != root_key, -s.score))
    for i, s in enumerate(ranked, 1):
        s.priority = i
    return sorted(scores, key=lambda s: (not s.prioritized, s.priority or 0, -s.score))
