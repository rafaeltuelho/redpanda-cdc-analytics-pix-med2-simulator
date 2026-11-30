// The engine's HTTP API and its SSE stream (app/med2/api.py).

import type { Case, CdcEvent, QueryRecord, ScamHop, Stats, StoryState, TraceParams, VictimView } from './types'

async function call<T>(method: 'GET' | 'POST', path: string, body?: unknown): Promise<T> {
  const r = await fetch(path, {
    method,
    headers: body === undefined ? {} : { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  if (!r.ok) {
    let msg = `${r.status} ${r.statusText}`
    try {
      const j = await r.json()
      msg = typeof j.detail === 'string' ? j.detail : JSON.stringify(j.detail)
    } catch { /* not JSON */ }
    throw new Error(msg)
  }
  return r.json() as Promise<T>
}

export const api = {
  story: () => call<StoryState>('GET', '/api/story'),
  traffic: (on: boolean) => call<StoryState>('POST', '/api/story/traffic', { on }),
  scam: () => call<StoryState>('POST', '/api/story/scam'),
  report: () => call<Case>('POST', '/api/story/report'),
  reset: () => call<StoryState>('POST', '/api/story/reset'),
  victim: () => call<VictimView>('GET', '/api/victim'),
  queries: (since = 0) => call<QueryRecord[]>('GET', `/api/queries?since=${since}`),
  trace: (rid: string, p: TraceParams) => call<Case>('POST', `/api/recoveries/${rid}/trace`, p),
  prioritize: (rid: string) => call<Case>('POST', `/api/recoveries/${rid}/prioritize`),
  block: (rid: string) => call<Case>('POST', `/api/recoveries/${rid}/block`),
  analysis: (rid: string, reject: string[]) => call<Case>('POST', `/api/recoveries/${rid}/analysis`, { reject }),
  refund: (rid: string) => call<Case>('POST', `/api/recoveries/${rid}/refund`),
}

export interface StreamHandlers {
  cdc: (e: CdcEvent) => void
  query: (q: QueryRecord) => void
  scam: (h: ScamHop) => void
  story: (s: Partial<StoryState> & { reset?: boolean }) => void
  stats: (s: Stats) => void
  ticker_error: (e: { error: string }) => void
  open: (connected: boolean) => void
}

export function openStream(h: StreamHandlers): () => void {
  const es = new EventSource('/api/stream')
  const on = <K extends Exclude<keyof StreamHandlers, 'open'>>(k: K) =>
    es.addEventListener(k, (m: MessageEvent) => (h[k] as (d: unknown) => void)(JSON.parse(m.data)))
  ;(['cdc', 'query', 'scam', 'story', 'stats', 'ticker_error'] as const).forEach(on)
  es.onopen = () => h.open(true)
  es.onerror = () => h.open(false)
  return () => es.close()
}

/** A tiny pub/sub so the SVG diagrams can animate CDC events without re-rendering React. */
type Fn<T> = (v: T) => void
export class Emitter<T> {
  private fns = new Set<Fn<T>>()
  on(fn: Fn<T>) { this.fns.add(fn); return () => { this.fns.delete(fn) } }
  emit(v: T) { this.fns.forEach(f => f(v)) }
}
export const cdcBus = new Emitter<CdcEvent>()
/** A write-back from the engine (NI, decision, refund) reached this bank's Postgres. */
export const writeBackBus = new Emitter<string>()
