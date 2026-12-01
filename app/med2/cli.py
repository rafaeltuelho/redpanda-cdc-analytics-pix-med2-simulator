"""Command line for the recovery engine.

  uv run med2 run                       run every stage on the newest OPEN recovery
  uv run med2 run --reject CER-001982   ... with Cerrado disagreeing with M2's NI
  uv run med2 recoveries                list recoveries as DICT sees them
  uv run med2 serve                     start the HTTP API on :8000
"""

from __future__ import annotations

import argparse
import sys

from .recovery import Case, Engine, StageError, _brl
from .trace import TraceError, TraceParams


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run every MED 2.0 stage on a recovery")
    r.add_argument("--recovery-id", help="default: the newest OPEN recovery")
    r.add_argument("--reject", nargs="*", default=[], help="account or NI IDs whose NI the PSP disagrees with")
    r.add_argument("--min-amount", type=int, default=TraceParams.min_transaction_amount, help="centavos")
    r.add_argument("--max-transactions", type=int, default=TraceParams.max_transactions)
    r.add_argument("--hop-window", type=int, default=TraceParams.hop_window_s, help="seconds")
    r.add_argument("--max-hops", type=int, default=TraceParams.max_hops)
    r.add_argument("--sql", action="store_true", help="print every Redpanda SQL statement")
    sub.add_parser("recoveries", help="list funds recoveries")
    s = sub.add_parser("serve", help="start the HTTP API")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8000)
    args = p.parse_args()

    if args.cmd == "serve":
        import uvicorn
        from . import api

        class Server(uvicorn.Server):
            def handle_exit(self, sig, frame):
                api.shutting_down.set()   # the console's event streams never close by themselves
                super().handle_exit(sig, frame)

        Server(uvicorn.Config(api.app, host=args.host, port=args.port, timeout_graceful_shutdown=3)).run()
        return

    engine = Engine()
    try:
        if args.cmd == "recoveries":
            for rec in engine.recoveries():
                print(f"{rec['recovery_id']:<18} {rec['status']:<10} {_brl(rec['contested_cents']):>14} "
                      f"recovered {_brl(rec['recovered_cents']):>12}  {rec['updated_at']:%Y-%m-%d %H:%M:%S}")
            return
        rec = engine.wait_for_recovery(args.recovery_id)
        rid = rec["recovery_id"]
        params = TraceParams(args.min_amount, args.max_transactions, args.hop_window, args.max_hops)
        stages = [
            ("Rastreio", lambda: engine.trace(rid, params), print_trace),
            ("Priorização", lambda: engine.prioritize(rid), print_scores),
            ("Bloqueio", lambda: engine.block(rid), print_nis),
            ("Análise", lambda: engine.analysis(rid, set(args.reject)), print_nis),
            ("Devolução", lambda: engine.refund(rid), print_nis),
        ]
        case = engine.case(rid)
        print(f"\n{rid}: {case.victim_account} contests {_brl(case.contested)} (root {case.root_e2e_id})")
        seen = 0
        for name, step, show in stages:
            q0 = len(engine.sql.log)
            case = step()
            print(f"\n== {name}")
            for e in case.events[seen:]:
                print(f"   {e['text']}")
            seen = len(case.events)
            show(case)
            print_queries(engine, q0, args.sql)
        print_summary(case)
    except (StageError, TraceError) as e:
        sys.exit(f"error: {e}")


def print_trace(c: Case) -> None:
    t = c.trace
    for e in t.edges:
        src, dst = t.nodes[e.src], t.nodes[e.dst]
        share = _brl(e.taint) if e.taint == e.amount else f"{_brl(e.taint)} of {_brl(e.amount)}"
        print(f"   hop {e.hop}  {src.account_id:<11} -> {dst.account_id if dst.kind != 'cash_out' else 'cash-out':<11} "
              f"{share:>24}  {e.state}")
    leaves = [n for n in t.nodes.values() if n.kind == "account" and n.stop]
    print("   stops: " + ", ".join(f"{n.account_id} {n.stop} ({_brl(n.taint_in - n.taint_out)} left)" for n in leaves))


def print_scores(c: Case) -> None:
    for s in c.scores:
        tag = f"NI #{s.priority}" if s.prioritized else "no NI"
        print(f"   {tag:<7} {s.account_id:<11} risk {s.risk:.2f} x {_brl(s.taint_in):>12} = {_brl(s.score):>12}  "
              f"{'; '.join(s.reasons)}")


def print_nis(c: Case) -> None:
    for n in sorted(c.nis.values(), key=lambda n: n.priority):
        extra = f"  refunded {_brl(n.refunded)}" if n.refunded else ""
        extra += "" if n.connected else "  (disconnected from the root)"
        print(f"   {n.ni_id}  {n.account_id:<11} asked {_brl(n.amount):>12}  blocked {_brl(n.blocked):>12}  "
              f"{n.status}{extra}")


def print_queries(engine: Engine, since: int, full: bool) -> None:
    qs = engine.sql.log[since:]
    if not qs:
        return
    print(f"   Redpanda SQL: {len(qs)} queries, {sum(q.ms for q in qs):.0f} ms total")
    for q in qs:
        print(f"     {q.ms:>6.0f} ms  {q.rows:>4} rows  {q.title}")
        if full:
            print("\n".join("        " + line for line in q.sql.splitlines()))


def print_summary(c: Case) -> None:
    s = c.summary()
    print(f"\n== Conclusão\n   contested {_brl(s['contested'])}   recovered {_brl(s['recovered'])} ({s['recovered_pct']}%)   "
          f"MED 1.0 {_brl(s['med1'])} ({s['med1_pct']}%)")
    print(f"   lost: cash-out {_brl(s['lost_cash_out'])}, not prioritized {_brl(s['not_prioritized'])}")


if __name__ == "__main__":
    main()
