"""HTTP API for the recovery engine. The web UI (milestone 4) drives the stages through it.

  GET  /api/recoveries                     recoveries DICT sees (via CDC)
  GET  /api/recoveries/{id}                the case: trace, scores, NIs, events, summary
  POST /api/recoveries/{id}/trace          body: trace parameters (all optional)
  POST /api/recoveries/{id}/prioritize
  POST /api/recoveries/{id}/block
  POST /api/recoveries/{id}/analysis       body: {"reject": ["CER-001982"]}
  POST /api/recoveries/{id}/refund         refunds, then Conclusão
  POST /api/recoveries/{id}/run            every stage; body: {"params": {...}, "reject": [...]}
  GET  /api/queries?since=N                the Redpanda SQL statements run so far
"""

from __future__ import annotations

from fastapi import Body, FastAPI, HTTPException
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel

from .recovery import Engine, StageError
from .trace import TraceError, TraceParams

app = FastAPI(title="MED 2.0 recovery engine")
engine = Engine()


class Params(BaseModel):
    min_transaction_amount: int = TraceParams.min_transaction_amount
    max_transactions: int = TraceParams.max_transactions
    hop_window_s: int = TraceParams.hop_window_s
    max_hops: int = TraceParams.max_hops

    def trace_params(self) -> TraceParams:
        return TraceParams(**self.model_dump())


class Analysis(BaseModel):
    reject: list[str] = []


class Run(BaseModel):
    params: Params = Params()
    reject: list[str] = []


def _do(fn, *args):
    try:
        return jsonable_encoder(fn(*args).dict())
    except (StageError, TraceError) as e:
        raise HTTPException(409, str(e)) from None


@app.get("/api/health")
def health():
    return {"ok": True, "rpsql": engine.s.rpsql_url, "topic_prefix": engine.s.topic_prefix}


@app.get("/api/recoveries")
def recoveries():
    return jsonable_encoder(engine.recoveries())


@app.get("/api/recoveries/{rid}")
def get_case(rid: str):
    try:
        return jsonable_encoder(engine.case(rid).dict())
    except StageError as e:
        raise HTTPException(404, str(e)) from None


@app.post("/api/recoveries/{rid}/trace")
def trace(rid: str, params: Params = Body(default_factory=Params)):
    return _do(engine.trace, rid, params.trace_params())


@app.post("/api/recoveries/{rid}/prioritize")
def prioritize(rid: str):
    return _do(engine.prioritize, rid)


@app.post("/api/recoveries/{rid}/block")
def block(rid: str):
    return _do(engine.block, rid)


@app.post("/api/recoveries/{rid}/analysis")
def analysis(rid: str, body: Analysis = Body(default_factory=Analysis)):
    return _do(engine.analysis, rid, set(body.reject))


@app.post("/api/recoveries/{rid}/refund")
def refund(rid: str):
    return _do(engine.refund, rid)


@app.post("/api/recoveries/{rid}/run")
def run(rid: str, body: Run = Body(default_factory=Run)):
    return _do(engine.run, rid, body.params.trace_params(), set(body.reject))


@app.get("/api/queries")
def queries(since: int = 0):
    return [q.dict() for q in engine.sql.log[since:]]
