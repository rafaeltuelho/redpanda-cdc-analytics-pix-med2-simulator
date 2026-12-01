// The MED 2.0 recovery console. Each story step calls the engine's API for real: the simulator
// plays the scam, the engine traces through Redpanda SQL and acts through the banks' Postgres,
// and the ticker shows the CDC records coming back. Layout and steps: design/pix-med2-ui-mockup.html.

import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { api, cdcBus, openStream, writeBackBus } from './api'
import { bankByIspb, brl } from './banks'
import { FlowDiagram } from './components/FlowDiagram'
import { MoneyTrail, type Reveal } from './components/MoneyTrail'
import { Analysts, Phone, type PhoneState, type PView } from './components/Participants'
import { Scoreboard, SqlDrawer, Ticker } from './components/Panels'
import { buildGraph } from './graph'
import type { Case, CdcEvent, QueryRecord, ScamState, Stats, TraceParams, VictimView } from './types'

const STAGES = ['Instauração', 'Rastreio', 'Priorização', 'Bloqueio', 'Análise', 'Devolução', 'Conclusão']
const ALLPG = ['pg_aurora', 'pg_vento', 'pg_cerrado', 'cn_aurora', 'cn_vento', 'cn_cerrado']
const DEFAULT_PARAMS: TraceParams = { min_transaction_amount: 5000, max_transactions: 20, hop_window_s: 6 * 3600, max_hops: 5 }
const ALL: Reveal = { hop: Infinity, nis: Infinity, refunds: Infinity }
const sleep = (ms: number) => new Promise(r => setTimeout(r, ms))
const hopsDone = (n: number) => `done · ${n} hop${n === 1 ? "" : "s"}`

interface Step { t: string; x: string; pv: PView; hot: string[]; wb?: boolean; stages: number[] }
const STEPS: Step[] = [
  { t: 'A normal day', pv: 'victim', stages: [], hot: [...ALLPG, 't_ledger', 't_med', 'ice'],
    x: 'Background Pix traffic between three institutions. Each bank’s Postgres ledger streams through its own CDC pipeline; 90 days of history sit in Iceberg.' },
  { t: 'The scam', pv: 'victim', stages: [], hot: [...ALLPG, 't_ledger'],
    x: 'Ana pays R$ 5.000 to a fake seller. Within minutes the money spreads across mule accounts in all three banks (the simulator plays it 10× faster).' },
  { t: '1 · Instauração', pv: 'victim', stages: [0], hot: ['pg_aurora', 'cn_aurora', 't_med', 'sql', 'ui'],
    x: 'Ana reports the scam in Aurora’s app. Aurora opens a Funds Recovery on the root transaction; CDC carries it to the MED layer in seconds.' },
  { t: '2 · Rastreio', pv: 'victim', stages: [1], hot: ['sql', 't_ledger', 'ice', 'ui'],
    x: 'Redpanda SQL has no recursive CTEs, so the engine runs one query per hop (breadth-first) with the BCB trace parameters. Open SQL to see each one, or change a parameter and re-run.' },
  { t: '3–4 · Priorização & Bloqueio', pv: 'bank', stages: [2, 3], hot: ['ui', ...ALLPG, 't_med', 'sql', 'ice'], wb: true,
    x: '90 days of history (Iceberg) rank the traced accounts. The engine writes infraction notifications (NIs) to each bank’s Postgres; blocks come back through CDC.' },
  { t: '5 · Análise', pv: 'bank', stages: [4], hot: [...ALLPG, 't_med', 'sql', 'ui'], wb: true,
    x: 'Receiving PSPs accept or reject each NI within 7 days. Only branches connected to the root can be refunded. Try rejecting Cerrado’s NI, then send the decisions.' },
  { t: '6–7 · Devolução & Conclusão', pv: 'victim', stages: [5], hot: ['ui', ...ALLPG, 't_ledger', 'sql'], wb: true,
    x: 'Refunds run in sequence: root receiver first, then by priority, each capped at what is still owed. Each refund is a new Pix that lands in Ana’s account via CDC.' },
]

/** Which step a case (from a reload, or another window) has reached. */
function stepOf(scam: ScamState | null, c: Case | null): number {
  if (c) {
    if (c.nis.some(n => n.refunded > 0) || c.status === 'CLOSED') return 6
    if (c.nis.some(n => n.decision)) return 5
    if (c.nis.length) return 4
    if (c.trace) return 3
    return 2
  }
  return scam?.lines.length ? 1 : 0
}

export function App() {
  const [step, setStep] = useState(0)
  const [busy, setBusy] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [connected, setConnected] = useState(true)
  const [view, setView] = useState<'rec' | 'arch'>('rec')
  const [pview, setPview] = useState<PView>('victim')
  const [flowOpen, setFlowOpen] = useState(false)
  const [sqlOpen, setSqlOpen] = useState(false)
  const [cdcOpen, setCdcOpen] = useState(false)   // the CDC ticker, hidden until the presenter asks for it
  const [traffic, setTraffic] = useState(false)
  const [scam, setScam] = useState<ScamState | null>(null)
  const [kase, setCase] = useState<Case | null>(null)
  const [reveal, setReveal] = useState<Reveal>(ALL)
  const [rejects, setRejects] = useState<Set<string>>(new Set())
  const [params, setParams] = useState<TraceParams>(DEFAULT_PARAMS)
  const [queries, setQueries] = useState<QueryRecord[]>([])
  const [ticker, setTicker] = useState<CdcEvent[]>([])
  const [stats, setStats] = useState<Stats | null>(null)
  const [victim, setVictim] = useState<VictimView | null>(null)
  const [rate, setRate] = useState(0)
  const [hopLabel, setHopLabel] = useState('hop 0')
  const stamps = useRef<number[]>([])
  const caseRef = useRef<Case | null>(null)
  caseRef.current = kase

  // ------------------------------------------------------------------ live data

  useEffect(() => {
    api.story().then(s => {
      setTraffic(s.traffic)
      setScam(s.scam)
      setCase(s.case)
      setStats(s.stats)
      setStep(stepOf(s.scam, s.case))
      if (s.case?.trace) setHopLabel(hopsDone(s.case.trace.rounds))
      setPview(STEPS[stepOf(s.scam, s.case)].pv)
    }).catch(e => setError(String(e.message ?? e)))
    api.queries().then(setQueries).catch(() => {})
    api.victim().then(setVictim).catch(() => {})
    return openStream({
      open: setConnected,
      cdc: e => {
        setTicker(t => [e, ...t].slice(0, 300))
        stamps.current.push(performance.now())
        cdcBus.emit(e)
        if (e.table === 'infraction_reports' || e.entry_type === 'MED_REFUND') writeBackBus.emit(bankByIspb(e.ispb).code)
      },
      query: q => setQueries(qs => (qs.some(x => x.seq === q.seq) ? qs : [...qs, q])),
      scam: h => setScam(s => (s ? { ...s, lines: s.lines.some(l => l.e2e === h.e2e) ? s.lines : [...s.lines, h], root: s.root ?? h.e2e } : s)),
      story: s => {
        if ('traffic' in s && s.traffic !== undefined) setTraffic(s.traffic)
        if (s.scam) setScam(s.scam)
      },
      stats: setStats,
      ticker_error: e => console.warn('ticker:', e.error),
    })
  }, [])

  useEffect(() => {
    const id = setInterval(() => {
      const now = performance.now()
      stamps.current = stamps.current.filter(t => now - t < 10_000)
      setRate(stamps.current.length / 10)
    }, 1000)
    return () => clearInterval(id)
  }, [])

  // ------------------------------------------------------------------ steps

  const run = useCallback(async (label: string, fn: () => Promise<void>) => {
    setBusy(label)
    setError(null)
    try { await fn() } catch (e) { setError((e as Error).message ?? String(e)) } finally { setBusy(null) }
  }, [])

  const animateTrace = async (c: Case) => {
    const maxHop = Math.max(0, ...(c.trace?.edges ?? []).map(e => e.hop))
    setReveal({ hop: 0, nis: 0, refunds: 0 })
    for (let h = 1; h <= maxHop; h++) {
      setHopLabel(`hop ${h}`)
      setReveal(r => ({ ...r, hop: h }))
      await sleep(1000)
    }
    setHopLabel(hopsDone(c.trace?.rounds ?? 0))
    setReveal(ALL)
  }

  const doTrace = (p: TraceParams) => run('Rastreio: tracing hop by hop in Redpanda SQL', async () => {
    const rid = caseRef.current!.recovery_id
    setReveal({ hop: 0, nis: 0, refunds: 0 })
    setHopLabel('tracing…')
    const c = await api.trace(rid, p)
    setCase(c)
    await animateTrace(c)
  })

  const enter = async (n: number) => {
    setStep(n)
    setPview(STEPS[n].pv)
    const rid = caseRef.current?.recovery_id
    if (n === 0) {
      api.victim().then(setVictim).catch(() => {})
      if (!traffic) api.traffic(true).then(s => setTraffic(s.traffic)).catch(e => setError(e.message))
    } else if (n === 1) {
      await run('The scam: the simulator is writing both legs of each transfer', async () => {
        setScam(null)
        const s = await api.scam()
        setScam(s.scam)
      })
    } else if (n === 2) {
      await run('Instauração: waiting for the recovery to arrive via CDC', async () => {
        const c = await api.report()
        setReveal({ hop: 0, nis: 0, refunds: 0 })
        setCase(c)
      })
    } else if (n === 3 && rid) {
      await doTrace(params)
    } else if (n === 4 && rid) {
      await run('Priorização: scoring from 90 days of history', async () => {
        const c = await api.prioritize(rid)
        setCase(c)
        setReveal({ ...ALL, nis: 0, refunds: 0 })
        await sleep(900)
        setBusy('Bloqueio: NIs written to the banks; waiting for CDC to confirm the blocks')
        const b = await api.block(rid)
        setCase(b)
        for (let i = 1; i <= b.nis.length; i++) {
          setReveal(r => ({ ...r, nis: i }))
          await sleep(450)
        }
        setReveal(r => ({ ...r, nis: Infinity }))
      })
    } else if (n === 6 && rid) {
      await run('Devolução: refunds in sequence, each confirmed via CDC', async () => {
        const c = await api.refund(rid)
        setCase(c)
        const k = c.nis.filter(x => x.refunded > 0).length
        setReveal(r => ({ ...r, refunds: 0 }))
        for (let i = 1; i <= k; i++) {
          setReveal(r => ({ ...r, refunds: i }))
          await sleep(900)
        }
        setReveal(ALL)
        api.victim().then(setVictim).catch(() => {})
      })
    }
  }

  const decided = !!kase?.nis.some(n => n.decision)
  const sendDecisions = () => run('Análise: banks send their decisions; waiting for CDC', async () => {
    const c = await api.analysis(caseRef.current!.recovery_id, [...rejects])
    setCase(c)
  })

  const canNext = !busy && (
    step === 0 ||
    (step === 1 && !!scam && !scam.running && !scam.error && scam.lines.length > 0) ||
    (step >= 2 && step <= 4 && !!kase) ||
    (step === 5 && !!kase)
  )
  const next = () => {
    if (!canNext) return
    if (step === 5 && !decided) return void sendDecisions()
    if (step < STEPS.length - 1) void enter(step + 1)
  }
  const newRun = () => run('Starting over', async () => {
    await api.reset()
    setScam(null); setCase(null); setRejects(new Set()); setReveal(ALL); setHopLabel('hop 0'); setParams(DEFAULT_PARAMS)
    await enter(0)
  })

  const nextRef = useRef(next)
  nextRef.current = next
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.target as HTMLElement).tagName === 'INPUT') return
      if (e.metaKey || e.ctrlKey || e.altKey) return
      const k = e.key.length === 1 ? e.key.toLowerCase() : e.key
      if (k === 'ArrowRight' || k === ' ') { e.preventDefault(); nextRef.current() }
      else if (k === 'f') setFlowOpen(o => !o)
      else if (k === 'q') setSqlOpen(o => !o)
      else if (k === 'c') setCdcOpen(o => !o)
      else if (k === 'a') setView(v => (v === 'arch' ? 'rec' : 'arch'))
    }
    addEventListener('keydown', onKey)
    return () => removeEventListener('keydown', onKey)
  }, [])

  // ------------------------------------------------------------------ derived

  const graph = useMemo(() => buildGraph(scam?.lines ?? [], kase?.trace ?? null), [scam, kase])
  const nisOrdered = useMemo(() => [...(kase?.nis ?? [])].sort((a, b) => a.priority - b.priority), [kase])
  const shownNis = nisOrdered.slice(0, reveal.nis)
  const refunds = nisOrdered.filter(n => n.refunded > 0).slice(0, reveal.refunds)
  const blocked = shownNis.reduce((a, n) => a + (decided && (n.decision === 'DISAGREED' || !n.connected) ? 0 : n.blocked_at_block), 0)
  const recovered = refunds.reduce((a, n) => a + n.refunded, 0)
  const closed = kase?.status === 'CLOSED' && reveal.refunds === Infinity
  const storyAccounts = useMemo(() => new Set([...graph.nodes.keys()]), [graph])
  const isStory = (e: CdcEvent) => e.topic === 'med_events' || storyAccounts.has(e.account_id ?? '')
  // The ticker scrolls and keeps everything. For 20 s after one of the case's own records
  // arrives, at most 5 background rows go above it, so it stays in view while the story moves.
  const newestStory = ticker.findIndex(isStory)
  const holdStory = newestStory >= 0 && Date.now() - Date.parse(ticker[newestStory].ts) < 20_000
  let noiseRows = 0
  const tickerRows = ticker.filter((_e, i) => !holdStory || i >= newestStory || noiseRows++ < 5).slice(0, 200)
  const S = STEPS[step]
  const activeStages = step === 6 && closed ? [6] : S.stages
  const lastQuery = queries[queries.length - 1] ?? null
  const retention = stats ? `${Math.round(stats.retention_s / 3600)} h` : '1 h'
  const phoneState: PhoneState = step === 0 ? 'home' : step === 1 ? 'sent' : step === 2 ? 'report' : step <= 5 ? 'tracing' : 'refunds'
  const vstage = step === 3 ? 1 : step === 4 ? 2 : step === 5 ? 3 : 1
  const summaryText = closed && kase
    ? <>Recovered <b style={{ color: 'var(--refund)' }}>{brl(kase.summary.recovered)}</b> of {brl(kase.contested)} ({Math.round(kase.summary.recovered_pct)}%). MED 1.0 would have stopped at the first account: <b>{brl(kase.summary.med1)} ({Math.round(kase.summary.med1_pct)}%)</b>.</>
    : S.x

  return (
    <>
      <header>
        <div className="brand">
          <div className="logo">M</div>
          <div><h1>MED 2.0 Recovery Console</h1>
            <small>{kase ? `${kase.recovery_id} · root ${kase.root_e2e_id.slice(-4)} · ${bankByIspb('11111111').name}` : 'Redpanda CDC · Iceberg · SQL — no open recovery'}</small></div>
        </div>
        <div className="tabs">
          <button className={view === 'rec' ? 'sel' : ''} onClick={() => setView('rec')}>Recovery</button>
          <button className={view === 'arch' ? 'sel' : ''} onClick={() => setView('arch')}>Architecture</button>
        </div>
        <div className="stages">
          {STAGES.map((s, i) => (
            <span key={s} title={s} className={'stage' + (activeStages.includes(i) ? ' active' : activeStages.length && i < Math.min(...activeStages) ? ' done' : '')}>{i + 1}. {s}</span>
          ))}
        </div>
        <div className="controls">
          <button className={'chip traffic' + (traffic ? ' on' : '')} title="Background Pix traffic from the simulator" aria-pressed={traffic}
            onClick={() => api.traffic(!traffic).then(s => setTraffic(s.traffic)).catch(e => setError(e.message))}>
            traffic {traffic ? 'on' : 'off'}</button>
          <button className={flowOpen ? 'on' : ''} style={{ visibility: view === 'rec' ? 'visible' : 'hidden' }} title="Data flow drawer (F)" onClick={() => setFlowOpen(o => !o)}>Flow</button>
          <button className={sqlOpen ? 'on' : ''} style={{ visibility: view === 'rec' ? 'visible' : 'hidden' }} title="SQL inspector drawer (Q)" onClick={() => setSqlOpen(o => !o)}>
            SQL <span className="chip" style={{ padding: '0 5px' }}>{queries.length}</span></button>
          <button className={cdcOpen ? 'on' : ''} title="CDC event ticker (C)" aria-pressed={cdcOpen} onClick={() => setCdcOpen(o => !o)}>CDC</button>
          <button disabled={!!busy || step === 0} onClick={newRun} title="Forget this recovery and play a new scam">New run</button>
          <button className="primary" disabled={!canNext || (step === 6)} onClick={next}>
            {step === 5 && !decided ? 'Send decisions ▶' : 'Next ▶'}</button>
        </div>
      </header>

      <div className="narr">
        <span className="num">{step + 1}/{STEPS.length}</span><b>{S.t}</b>
        <span className="t">{summaryText}</span>
        {busy && <span className="busy"><i />{busy}</span>}
        {error && <span className="err" title={error}>{error}</span>}
        {scam?.error && step === 1 && <span className="err" title={scam.error}>simulator: {scam.error.split('\n').pop()}</span>}
        <div className="dots">{STEPS.map((s, i) => <i key={s.t} title={s.t} className={i <= step ? 'on' : ''} />)}</div>
      </div>

      <div id="view-rec" className={(view === 'rec' ? '' : 'hidden-view') + (cdcOpen ? '' : ' cdc-off')}>
        <div className="recmain">
          <section className="panel pcol">
            <div className="seg">
              <button className={pview === 'victim' ? 'sel' : ''} onClick={() => setPview('victim')}>Victim · Aurora app</button>
              <button className={pview === 'bank' ? 'sel' : ''} onClick={() => setPview('bank')}>Bank analysts</button>
            </div>
            <div className="pbody">
              {pview === 'victim'
                ? <Phone state={phoneState} victim={victim} root={scam?.lines[0]} kase={kase} vstage={vstage}
                    hops={kase?.trace ? (reveal.hop === Infinity ? kase.trace.rounds : Math.max(0, reveal.hop)) : 0}
                    blocked={blocked} recovered={recovered} refunds={refunds} closed={closed}
                    onReport={step === 1 && canNext ? next : undefined} />
                : <Analysts kase={kase} shown={shownNis} deciding={step === 5 && !decided} rejects={rejects} busy={!!busy}
                    onToggle={(a, r) => setRejects(s => { const n = new Set(s); if (r) n.add(a); else n.delete(a); return n })}
                    onSend={sendDecisions} />}
            </div>
          </section>

          <MoneyTrail graph={graph} kase={kase} reveal={reveal} decided={decided} lastQuery={lastQuery} hopLabel={hopLabel} onOpenSql={() => setSqlOpen(true)} />

          <section className={'panel drawer left' + (flowOpen ? ' open' : '')}>
            <div className="ph">Data flow<span className="chip">coordinator view</span><button className="x" onClick={() => setFlowOpen(false)}>✕</button></div>
            <FlowDiagram hot={S.hot} writeBack={!!S.wb} retention={retention} />
            <div className="flowstats">
              <div className="stat"><b>{rate.toFixed(1)}</b><small>CDC events / s</small></div>
              <div className="stat"><b>{stats ? stats.pix_ledger.iceberg_only.toLocaleString('en-US') : '–'}</b><small>ledger rows only in Iceberg</small></div>
            </div>
          </section>

          <SqlDrawer open={sqlOpen} onClose={() => setSqlOpen(false)} queries={queries} params={params} setParams={setParams}
            editable={step <= 3 && !kase?.nis.length && !busy} canRerun={step === 3 && !!kase && !busy} onRerun={() => void doTrace(params)} />
        </div>

        <div className="recfoot">
          <section className="panel cdc">
            <div className="ph">CDC events · postgres_cdc → pix_ledger / med_events · read back through Redpanda SQL<span className="sp" /><span className="chip">3 pipelines</span></div>
            <Ticker events={tickerRows} isStory={isStory} />
          </section>
          <Scoreboard contested={kase?.contested ?? 0} blocked={blocked} recovered={recovered}
            med1Pct={kase?.nis.length ? kase.summary.med1_pct : null} status={kase?.status ?? ''}
            analysisOn={step >= 5} refundOn={step === 6 || (step === 5 && decided)} />
        </div>
      </div>

      <div id="view-arch" className={(view === 'arch' ? '' : 'hidden-view') + (cdcOpen ? '' : ' cdc-off')}>
        <section className="panel archmain">
          <div className="ph">Architecture · live<span className="sp" /><span className="chip">same events as the Recovery view</span></div>
          <FlowDiagram big hot={S.hot} writeBack={!!S.wb} retention={retention} />
          <div className="flowstats" style={{ gridTemplateColumns: 'repeat(4,1fr)' }}>
            <div className="stat"><b>{rate.toFixed(1)}</b><small>CDC events / s</small></div>
            <div className="stat"><b>{stats ? stats.pix_ledger.iceberg_only.toLocaleString('en-US') : '–'}</b><small>ledger rows only in Iceberg (older than retention)</small></div>
            <div className="stat"><b>{stats ? stats.pix_ledger.total.toLocaleString('en-US') : '–'}</b><small>ledger rows, live + Iceberg</small></div>
            <div className="stat"><b>{retention}</b><small>topic retention · 60 s Iceberg lag target</small></div>
          </div>
        </section>
        <section className="panel">
          <div className="ph">Components</div>
          <div className="comps">
            {COMPONENTS.map(c => (
              <div key={c.title} className={'comp' + (c.ids.some(i => S.hot.includes(i)) ? ' hot' : '')}>
                <h4><i style={{ background: c.color }} />{c.title}</h4>
                <ul>{c.items.map((it, i) => <li key={i}>{it}</li>)}</ul>
              </div>
            ))}
          </div>
        </section>
        <section className="panel cdc">
          <div className="ph">CDC events</div>
          <Ticker events={tickerRows} isStory={isStory} />
        </section>
      </div>

      {!connected && <div className="offline">Lost the event stream to the API; reconnecting…</div>}
    </>
  )
}

const COMPONENTS = [
  { title: 'Bank ledgers · Postgres ×3', color: 'var(--aurora)', ids: ['pg_aurora', 'pg_vento', 'pg_cerrado'],
    items: [<><code>ledger_entries</code>, <code>funds_recoveries</code>, <code>infraction_reports</code></>, 'Logical replication on; apps untouched'] },
  { title: 'Redpanda Connect · 3 pipelines', color: 'var(--ni)', ids: ['cn_aurora', 'cn_vento', 'cn_cerrado'],
    items: [<><code>postgres_cdc</code> → flatten (Bloblang)</>, <>enrich: <code>sql_select</code> + cache (account age, KYC)</>, <>route by table → <code>schema_registry_encode</code></>] },
  { title: 'Topics · Iceberg-enabled', color: '#f472b6', ids: ['t_ledger', 't_med'],
    items: [<><code>pix_ledger</code> keyed by E2E ID</>, <><code>med_events</code> keyed by recovery ID</>, 'Short retention: history only lives in Iceberg'] },
  { title: 'Iceberg tables', color: 'var(--ice)', ids: ['ice'], items: ['Parquet in S3, AWS Glue REST catalog', '90 days of Pix + past MED cases'] },
  { title: 'Redpanda SQL', color: '#f472b6', ids: ['sql'],
    items: [<>One <code>SELECT</code> spans live topic + Iceberg</>, 'Postgres wire; read-only; no recursive CTEs → one query per hop'] },
  { title: 'Recovery console', color: 'var(--refund)', ids: ['ui'],
    items: ['FastAPI + React; plays DICT/GRAF', 'Writes NIs, blocks, refunds to bank Postgres → back via CDC'] },
]
