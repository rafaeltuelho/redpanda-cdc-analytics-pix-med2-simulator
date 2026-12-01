"""HTTP API for the recovery engine, and the web console's backend (milestone 4).

Engine (one MED 2.0 stage per call):
  GET  /api/recoveries                     recoveries DICT sees (via CDC)
  GET  /api/recoveries/{id}                the case: trace, scores, NIs, events, summary
  POST /api/recoveries/{id}/trace          body: trace parameters (all optional)
  POST /api/recoveries/{id}/prioritize
  POST /api/recoveries/{id}/block
  POST /api/recoveries/{id}/analysis       body: {"reject": ["CER-001982"]}
  POST /api/recoveries/{id}/refund         refunds, then Conclusão
  POST /api/recoveries/{id}/run            every stage; body: {"params": {...}, "reject": [...]}
  GET  /api/queries?since=N                the Redpanda SQL statements run so far

Console (the presenter's story and live data):
  GET  /api/story                          traffic on/off, the scam's hops, the open recovery and its case
  POST /api/story/traffic                  body: {"on": true, "rate": 2}: background Pix traffic
  POST /api/story/scam                     play the scripted scam (returns at once; hops stream)
  POST /api/story/report                   the victim reports; returns the case once CDC delivers it
  POST /api/story/reset                    forget the scam and recovery (data stays)
  GET  /api/victim                         the victim's derived balance and latest entries
  GET  /api/stream                         SSE: cdc, query, scam, story and stats events

The built UI (ui/dist) is served at /.
"""

from __future__ import annotations

import asyncio
import json
import threading
from contextlib import asynccontextmanager

from fastapi import Body, FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from .config import ROOT
from .recovery import Engine, StageError
from .story import Bus, Story, Ticker, stream_queries, victim_view
from .trace import TraceError, TraceParams

engine = Engine()
bus = Bus()
story = Story(engine, bus)
ticker = Ticker(engine.s, bus, retention_s=engine.s.retention_ms // 1000)
stream_queries(engine, bus)
shutting_down = threading.Event()   # set by `med2 serve` on Ctrl+C, so open event streams end


@asynccontextmanager
async def lifespan(_: FastAPI):
    ticker.start()
    yield
    ticker.stop.set()
    story.shutdown()


app = FastAPI(title="MED 2.0 recovery engine", lifespan=lifespan)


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


class Traffic(BaseModel):
    on: bool = True
    rate: float | None = None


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


# ---------------------------------------------------------------------- console


@app.get("/api/story")
def get_story():
    return jsonable_encoder(story.state() | {"stats": getattr(ticker, "stats", None), "bus_seq": bus.seq})


@app.post("/api/story/traffic")
def traffic(body: Traffic = Body(default_factory=Traffic)):
    return jsonable_encoder(story.set_traffic(body.on, body.rate))


@app.post("/api/story/scam")
def scam():
    try:
        return jsonable_encoder(story.start_scam())
    except RuntimeError as e:
        raise HTTPException(409, str(e)) from None


@app.post("/api/story/report")
def report():
    try:
        return jsonable_encoder(story.report())
    except (RuntimeError, StageError) as e:
        raise HTTPException(409, str(e)) from None


@app.post("/api/story/reset")
def reset():
    return jsonable_encoder(story.reset())


@app.get("/api/victim")
def victim():
    return jsonable_encoder(victim_view(ticker.sql))


@app.get("/api/stream")
async def stream(request: Request, since: int | None = None):
    last = request.headers.get("last-event-id")
    seq = int(last) if last and last.isdigit() else (bus.seq if since is None else since)

    async def events():
        nonlocal seq
        yield "retry: 2000\n\n"
        idle = 0.0
        # Poll the bus without blocking a thread: a thread parked in a wait keeps the server
        # from shutting down on Ctrl+C while a browser holds the stream open.
        while not shutting_down.is_set() and not await request.is_disconnected():
            batch = bus.since(seq, 0)
            if not batch:
                await asyncio.sleep(0.2)
                idle += 0.2
                if idle >= 10:
                    idle = 0.0
                    yield ": keep-alive\n\n"
                continue
            idle = 0.0
            for e in batch:
                seq = e["seq"]
                yield f"id: {seq}\nevent: {e['type']}\ndata: {json.dumps(jsonable_encoder(e['data']))}\n\n"

    return StreamingResponse(events(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


UI_DIST = ROOT / "ui" / "dist"
if UI_DIST.is_dir():
    app.mount("/", StaticFiles(directory=UI_DIST, html=True), name="ui")
