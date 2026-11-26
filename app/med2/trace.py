"""Rastreio: follow the money from the root transaction, one Redpanda SQL query per hop.

Redpanda SQL has no WITH RECURSIVE (tested on 1.5.3: syntax error), so the trace is
breadth-first: each round asks where the frontier accounts' money went within HopWindow.
Rules are in design/pix-med2-demo.md section 5.1.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta

from .banks import BANKS
from .rpsql import RedpandaSQL


@dataclass
class TraceParams:
    """The four DICT trace parameters, under their official names."""
    min_transaction_amount: int = 5_000      # centavos (R$ 50)
    max_transactions: int = 20
    hop_window_s: int = 6 * 3600
    max_hops: int = 5

    @property
    def hop_window(self) -> timedelta:
        return timedelta(seconds=self.hop_window_s)


@dataclass
class Node:
    key: str                 # "<ispb>:<account_id>", or "cash:<e2e>" for a cash-out
    ispb: str
    account_id: str
    kind: str                # victim | account | cash_out
    hop: int
    institution: str = ""
    taint_in: int = 0        # tainted centavos that arrived here
    taint_out: int = 0       # tainted centavos that left again
    arrived_at: datetime | None = None
    kyc_tier: int | None = None
    opened_at: datetime | None = None
    stop: str = ""           # why the trail ends here: at_rest | cash_out | max_hops | max_transactions | in_flight


@dataclass
class Edge:
    e2e: str
    src: str
    dst: str
    amount: int
    taint: int               # FIFO share of this transfer that is scam money
    entry_type: str
    hop: int
    debited_at: datetime
    credited_at: datetime | None
    state: str               # settled | in_flight | cash_out


@dataclass
class Trace:
    params: TraceParams
    root_e2e: str
    nodes: dict[str, Node] = field(default_factory=dict)
    edges: list[Edge] = field(default_factory=list)
    rounds: int = 0

    @property
    def root_receiver(self) -> Node:
        return self.nodes[self.edges[0].dst]

    def inbound(self, key: str) -> list[Edge]:
        return [e for e in self.edges if e.dst == key and e.taint > 0]

    def dict(self) -> dict:
        return {"params": asdict(self.params), "root_e2e": self.root_e2e, "rounds": self.rounds,
                "nodes": [asdict(n) for n in self.nodes.values()], "edges": [asdict(e) for e in self.edges]}


class TraceError(Exception):
    pass


# Both legs of a transfer share the end-to-end ID, so a self-join pairs the debit (money out)
# with the credit (money in). A debit with no credit yet is in flight; a cash-out has none.
EDGE_COLUMNS = """d.end_to_end_id, d.ispb AS from_ispb, d.account_id AS from_acct,
       d.counterparty_ispb AS to_ispb_d, d.counterparty_acct AS to_acct_d,
       c.ispb AS to_ispb, c.account_id AS to_acct,
       d.amount_cents, d.entry_type,
       d.occurred_at AS debited_at, c.occurred_at AS credited_at,
       c.kyc_tier AS to_kyc_tier, c.account_opened_at AS to_opened_at"""


def _key(ispb: str, account_id: str) -> str:
    return f"{ispb}:{account_id}"


def run_trace(sql: RedpandaSQL, root_e2e: str, contested_cents: int, params: TraceParams) -> Trace:
    t = Trace(params=params, root_e2e=root_e2e)
    L = sql.ledger

    root = []
    for _ in range(10):   # the root's credit leg can trail the debit by a moment
        root = sql.query("Root transaction (the payment the victim contests)", f"""
            SELECT {EDGE_COLUMNS}
            FROM {L} d
            LEFT JOIN {L} c ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
            WHERE d.direction = 'DEBIT' AND d.end_to_end_id = %s""", [root_e2e])
        if root and root[0]["credited_at"]:
            break
        time.sleep(1)
    if not root:
        raise TraceError(f"root transaction {root_e2e} is not in pix_ledger yet")
    r = root[0]
    if not r["credited_at"]:
        raise TraceError(f"root transaction {root_e2e} has no credit leg yet")

    victim = _node(t, r["from_ispb"], r["from_acct"], "victim", hop=0)
    first = _node(t, r["to_ispb"], r["to_acct"], "account", hop=1, kyc=r["to_kyc_tier"], opened=r["to_opened_at"])
    taint = min(r["amount_cents"], contested_cents)
    first.taint_in, first.arrived_at = taint, r["credited_at"]
    victim.taint_out = taint
    t.edges.append(Edge(root_e2e, victim.key, first.key, r["amount_cents"], taint, r["entry_type"], 0,
                        r["debited_at"], r["credited_at"], "settled"))

    frontier = [first]
    processed: set[str] = {victim.key}
    pending: list[Edge] = []          # in-flight edges, re-checked every round
    traced = 1

    for hop in range(1, params.max_hops + 1):
        frontier += _settle(sql, t, pending, hop)
        frontier = list({n.key: n for n in frontier if n.key not in processed}.values())
        if not frontier:
            break
        t.rounds = hop

        # One condition per frontier account: its own HopWindow starts when the taint arrived.
        conds, args = [], [params.min_transaction_amount]
        for n in frontier:
            conds.append("(d.ispb = %s AND d.account_id = %s AND d.occurred_at >= %s AND d.occurred_at < %s)")
            args += [n.ispb, n.account_id, n.arrived_at, n.arrived_at + params.hop_window]
        rows = sql.query(f"Hop {hop}: where did the money go from {_names(frontier)}", f"""
            SELECT {EDGE_COLUMNS}
            FROM {L} d
            LEFT JOIN {L} c ON c.end_to_end_id = d.end_to_end_id AND c.direction = 'CREDIT'
            WHERE d.direction = 'DEBIT'
              AND d.entry_type IN ('PIX', 'CASH_OUT')
              AND d.amount_cents >= %s
              AND ({' OR '.join(conds)})
            ORDER BY d.occurred_at""", args)

        out_by_node: dict[str, list[dict]] = {}
        for row in rows:
            out_by_node.setdefault(_key(row["from_ispb"], row["from_acct"]), []).append(row)

        next_frontier: list[Node] = []
        for n in frontier:
            processed.add(n.key)
            remaining = n.taint_in
            # FIFO: the taint goes out with the next debits after it arrived, oldest first.
            for row in out_by_node.get(n.key, []):
                if remaining <= 0:
                    break
                if traced >= params.max_transactions:
                    n.stop = "max_transactions"
                    break
                share = min(row["amount_cents"], remaining)
                remaining -= share
                traced += 1
                next_frontier += _follow(t, n, row, share, hop, pending)
            n.taint_out = n.taint_in - remaining
            if not n.stop and n.taint_out == 0:
                n.stop = "at_rest"
        frontier = next_frontier
        if traced >= params.max_transactions:
            for n in frontier:
                n.stop = n.stop or "max_transactions"
            frontier = []
            break

    for n in frontier:
        if n.key not in processed and not n.stop:
            n.stop = "max_hops"
    # Last chance for in-flight legs to land before the trace is handed on.
    for _ in range(5):
        if not pending:
            break
        time.sleep(1)
        for n in _settle(sql, t, pending, t.rounds + 1):
            n.stop = n.stop or "max_hops"
    for e in pending:
        t.nodes[e.dst].stop = "in_flight"
    for n in t.nodes.values():
        if n.kind == "account" and not n.stop and n.taint_out == 0:
            n.stop = "at_rest"
    return t


def _node(t: Trace, ispb: str, account_id: str, kind: str, hop: int, kyc=None, opened=None) -> Node:
    key = _key(ispb, account_id)
    n = t.nodes.get(key)
    if n is None:
        n = t.nodes[key] = Node(key, ispb, account_id, kind, hop, institution=BANKS[ispb].name if ispb in BANKS else ispb)
    if kyc is not None:
        n.kyc_tier = kyc
    if opened is not None:
        n.opened_at = opened
    return n


def _follow(t: Trace, src: Node, row: dict, share: int, hop: int, pending: list[Edge]) -> list[Node]:
    """Add the edge for one tainted debit; return the receiving node if it joins the frontier."""
    if row["entry_type"] == "CASH_OUT":
        cash = t.nodes[f"cash:{row['end_to_end_id']}"] = Node(
            f"cash:{row['end_to_end_id']}", src.ispb, "CASH", "cash_out", hop + 1,
            institution=src.institution, taint_in=share, arrived_at=row["debited_at"], stop="cash_out")
        t.edges.append(Edge(row["end_to_end_id"], src.key, cash.key, row["amount_cents"], share,
                            "CASH_OUT", hop, row["debited_at"], None, "cash_out"))
        return []
    if row["credited_at"] is None:
        dst = _node(t, row["to_ispb_d"], row["to_acct_d"], "account", hop + 1)
        e = Edge(row["end_to_end_id"], src.key, dst.key, row["amount_cents"], share, row["entry_type"],
                 hop, row["debited_at"], None, "in_flight")
        t.edges.append(e)
        pending.append(e)
        return []
    dst = _node(t, row["to_ispb"], row["to_acct"], "account", hop + 1, kyc=row["to_kyc_tier"], opened=row["to_opened_at"])
    dst.taint_in += share
    dst.arrived_at = min(filter(None, [dst.arrived_at, row["credited_at"]]))
    t.edges.append(Edge(row["end_to_end_id"], src.key, dst.key, row["amount_cents"], share,
                        row["entry_type"], hop, row["debited_at"], row["credited_at"], "settled"))
    return [dst]


def _settle(sql: RedpandaSQL, t: Trace, pending: list[Edge], hop: int) -> list[Node]:
    """Re-check in-flight edges: a credit leg that has landed turns the dashed edge solid."""
    if not pending:
        return []
    rows = sql.query(f"Hop {hop}: did the in-flight transfers land?", f"""
        SELECT end_to_end_id, ispb, account_id, occurred_at, kyc_tier, account_opened_at
        FROM {sql.ledger}
        WHERE direction = 'CREDIT' AND end_to_end_id = ANY(%s)""", [[e.e2e for e in pending]])
    landed = {r["end_to_end_id"]: r for r in rows}
    joined = []
    for e in list(pending):
        r = landed.get(e.e2e)
        if not r:
            continue
        pending.remove(e)
        e.state, e.credited_at = "settled", r["occurred_at"]
        dst = _node(t, r["ispb"], r["account_id"], "account", e.hop + 1, kyc=r["kyc_tier"], opened=r["account_opened_at"])
        dst.taint_in += e.taint
        dst.arrived_at = min(filter(None, [dst.arrived_at, r["occurred_at"]]))
        joined.append(dst)
    return joined


def _names(nodes: list[Node]) -> str:
    names = [n.account_id for n in nodes]
    return ", ".join(names) if len(names) <= 3 else f"{', '.join(names[:3])} and {len(names) - 3} more"
