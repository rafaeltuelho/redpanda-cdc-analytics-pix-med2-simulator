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
import { LANGS, MED_STAGES, useI18n, type Dict } from './i18n'
import type { Case, CdcEvent, QueryRecord, ScamState, Stats, TraceParams, VictimView } from './types'

const ALLPG = ['pg_aurora', 'pg_vento', 'pg_cerrado', 'cn_aurora', 'cn_vento', 'cn_cerrado']
const DEFAULT_PARAMS: TraceParams = { min_transaction_amount: 5000, max_transactions: 20, hop_window_s: 6 * 3600, max_hops: 5 }
const ALL: Reveal = { hop: Infinity, nis: Infinity, refunds: Infinity }
const sleep = (ms: number) => new Promise(r => setTimeout(r, ms))
type HopLabel = { k: 'hop' | 'done'; n: number } | { k: 'tracing' }
const hopText = (t: Dict, h: HopLabel) => (h.k === 'tracing' ? t.tracing : h.k === 'hop' ? t.hop(h.n) : t.hopsDone(h.n))
type Busy = keyof Dict['busy']

// Each step's title and narration live in i18n.tsx (t.steps), in the same order.
interface Step { pv: PView; hot: string[]; wb?: boolean; stages: number[] }
const STEPS: Step[] = [
  { pv: 'victim', stages: [], hot: [...ALLPG, 't_ledger', 't_med', 'ice'] },
  { pv: 'victim', stages: [], hot: [...ALLPG, 't_ledger'] },
  { pv: 'victim', stages: [0], hot: ['pg_aurora', 'cn_aurora', 't_med', 'sql', 'ui'] },
  { pv: 'victim', stages: [1], hot: ['sql', 't_ledger', 'ice', 'ui'] },
  { pv: 'bank', stages: [2, 3], hot: ['ui', ...ALLPG, 't_med', 'sql', 'ice'], wb: true },
  { pv: 'bank', stages: [4], hot: [...ALLPG, 't_med', 'sql', 'ui'], wb: true },
  { pv: 'victim', stages: [5], hot: ['ui', ...ALLPG, 't_ledger', 'sql'], wb: true },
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
  const { t, lang, setLang, num } = useI18n()
  const [step, setStep] = useState(0)
  const [busy, setBusy] = useState<Busy | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [connected, setConnected] = useState(true)
  const [view, setView] = useState<'rec' | 'arch'>('rec')
  const [pview, setPview] = useState<PView>('victim')
  const [flowOpen, setFlowOpen] = useState(false)
  const [sqlOpen, setSqlOpen] = useState(false)
  const [appOpen, setAppOpen] = useState(false)   // the victim's app / bank analysts column, hidden until shown
  const [cdcOpen, setCdcOpen] = useState(false)   // the CDC ticker, hidden until the presenter asks for it
  const [compsOpen, setCompsOpen] = useState(false) // the architecture tab's Components panel, hidden too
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
  const [phoneHome, setPhoneHome] = useState(false)   // Ana tapped "Recovery closed" and is back on her app's home
  const [rate, setRate] = useState(0)
  const [hopLabel, setHopLabel] = useState<HopLabel>({ k: 'hop', n: 0 })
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
      if (s.case?.trace) setHopLabel({ k: 'done', n: s.case.trace.rounds })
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
      query: q => {
        setQueries(qs => (qs.some(x => x.seq === q.seq) ? qs : [...qs, q]))
        if (q.seq === 1) setSqlOpen(true)   // the engine's first statement of a run opens the SQL panel once
      },
      scam: h => setScam(s => (s ? { ...s, lines: s.lines.some(l => l.e2e === h.e2e) ? s.lines : [...s.lines, h], root: s.root ?? h.e2e } : s)),
      story: s => {
        if ('traffic' in s && s.traffic !== undefined) setTraffic(s.traffic)
        if (s.scam) setScam(s.scam)
        if (s.reset) setQueries([])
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

  const run = useCallback(async (label: Busy, fn: () => Promise<void>) => {
    setBusy(label)
    setError(null)
    try { await fn() } catch (e) { setError((e as Error).message ?? String(e)) } finally { setBusy(null) }
  }, [])

  const animateTrace = async (c: Case) => {
    const maxHop = Math.max(0, ...(c.trace?.edges ?? []).map(e => e.hop))
    setReveal({ hop: 0, nis: 0, refunds: 0 })
    for (let h = 1; h <= maxHop; h++) {
      setHopLabel({ k: 'hop', n: h })
      setReveal(r => ({ ...r, hop: h }))
      await sleep(1000)
    }
    setHopLabel({ k: 'done', n: c.trace?.rounds ?? 0 })
    setReveal(ALL)
  }

  const doTrace = (p: TraceParams) => run('trace', async () => {
    const rid = caseRef.current!.recovery_id
    setReveal({ hop: 0, nis: 0, refunds: 0 })
    setHopLabel({ k: 'tracing' })
    const c = await api.trace(rid, p)
    setCase(c)
    await animateTrace(c)
  })

  const enter = async (n: number) => {
    setStep(n)
    setPhoneHome(false)
    setPview(STEPS[n].pv)
    const rid = caseRef.current?.recovery_id
    if (n === 0) {
      api.victim().then(setVictim).catch(() => {})
      if (!traffic) api.traffic(true).then(s => setTraffic(s.traffic)).catch(e => setError(e.message))
    } else if (n === 1) {
      await run('scam', async () => {
        setScam(null)
        const s = await api.scam()
        setScam(s.scam)
      })
    } else if (n === 2) {
      await run('report', async () => {
        const c = await api.report()
        setReveal({ hop: 0, nis: 0, refunds: 0 })
        setCase(c)
      })
    } else if (n === 3 && rid) {
      await doTrace(params)
    } else if (n === 4 && rid) {
      await run('prioritize', async () => {
        const c = await api.prioritize(rid)
        setCase(c)
        setReveal({ ...ALL, nis: 0, refunds: 0 })
        await sleep(900)
        setBusy('block')
        const b = await api.block(rid)
        setCase(b)
        for (let i = 1; i <= b.nis.length; i++) {
          setReveal(r => ({ ...r, nis: i }))
          await sleep(450)
        }
        setReveal(r => ({ ...r, nis: Infinity }))
      })
    } else if (n === 6 && rid) {
      await run('refund', async () => {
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
  const sendDecisions = () => run('analysis', async () => {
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
  const newRun = () => run('reset', async () => {
    await api.reset()
    setScam(null); setCase(null); setRejects(new Set()); setReveal(ALL); setHopLabel({ k: 'hop', n: 0 }); setParams(DEFAULT_PARAMS); setQueries([])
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
      else if (k === 'b') setAppOpen(o => !o)
      else if (k === 'p') setCompsOpen(o => !o)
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
  const ST = t.steps[step]
  const activeStages = step === 6 && closed ? [6] : S.stages
  const lastQuery = queries[queries.length - 1] ?? null
  const retention = stats ? `${Math.round(stats.retention_s / 3600)} h` : '1 h'
  const phoneState: PhoneState = step === 0 || phoneHome ? 'home' : step === 1 ? 'sent' : step === 2 ? 'report' : step <= 5 ? 'tracing' : 'refunds'
  const vstage = step === 3 ? 1 : step === 4 ? 2 : step === 5 ? 3 : 1
  const summaryText = closed && kase
    ? t.summary(brl(kase.summary.recovered), brl(kase.contested), Math.round(kase.summary.recovered_pct), brl(kase.summary.med1), Math.round(kase.summary.med1_pct))
    : ST.x

  return (
    <>
      <header>
        <div className="brand">
          <div className="logo">M</div>
          <div><h1>{t.title}</h1>
            <small>{kase ? t.caseLine(kase.recovery_id, kase.root_e2e_id.slice(-4), bankByIspb('11111111').name) : t.noRecovery}</small></div>
        </div>
        <div className="tabs">
          <button className={view === 'rec' ? 'sel' : ''} onClick={() => setView('rec')}>{t.tabRecovery}</button>
          <button className={view === 'arch' ? 'sel' : ''} onClick={() => setView('arch')}>{t.tabArchitecture}</button>
        </div>
        <div className="stages">
          {MED_STAGES.map((s, i) => (
            <span key={s} title={t.stages[i] === s ? s : `${t.stages[i]} (${s})`} className={'stage' + (activeStages.includes(i) ? ' active' : activeStages.length && i < Math.min(...activeStages) ? ' done' : '')}>{i + 1}<span className="sname">. {t.stages[i]}</span></span>
          ))}
        </div>
        <div className="controls">
          <div className="lang" role="group" aria-label={t.language}>
            {LANGS.map(l => <button key={l.code} className={lang === l.code ? 'sel' : ''} aria-pressed={lang === l.code} onClick={() => setLang(l.code)}>{l.label}</button>)}
          </div>
          <button className={'chip traffic' + (traffic ? ' on' : '')} title={t.trafficTitle} aria-pressed={traffic}
            onClick={() => api.traffic(!traffic).then(s => setTraffic(s.traffic)).catch(e => setError(e.message))}>
            {t.traffic(traffic)}</button>
          <button className={appOpen ? 'on' : ''} style={{ visibility: view === 'rec' ? 'visible' : 'hidden' }} title={t.appTitle} aria-pressed={appOpen} onClick={() => setAppOpen(o => !o)}>{t.app}</button>
          {view === 'rec'
            ? <button className={flowOpen ? 'on' : ''} title={t.flowTitle} onClick={() => setFlowOpen(o => !o)}>{t.flow}</button>
            : <button className={compsOpen ? 'on' : ''} title={t.compsTitle} aria-pressed={compsOpen} onClick={() => setCompsOpen(o => !o)}>{t.components}</button>}
          <button className={sqlOpen ? 'on' : ''} style={{ visibility: view === 'rec' ? 'visible' : 'hidden' }} title={t.sqlTitle} onClick={() => setSqlOpen(o => !o)}>
            SQL <span className="chip" style={{ padding: '0 5px' }}>{queries.length}</span></button>
          <button className={cdcOpen ? 'on' : ''} title={t.cdcTitle} aria-pressed={cdcOpen} onClick={() => setCdcOpen(o => !o)}>CDC</button>
          <button disabled={!!busy || step === 0} onClick={newRun} title={t.newRunTitle}>{t.newRun}</button>
          <button className="primary" disabled={!canNext || (step === 6)} onClick={next}>
            {step === 5 && !decided ? t.sendDecisionsNext : t.next}</button>
        </div>
      </header>

      <div className="narr">
        <span className="num">{step + 1}/{STEPS.length}</span><b>{ST.t}</b>
        <span className="t">{summaryText}</span>
        {busy && <span className="busy"><i />{t.busy[busy]}</span>}
        {error && <span className="err" title={error}>{error}</span>}
        {scam?.error && step === 1 && <span className="err" title={scam.error}>{t.simulator}: {scam.error.split('\n').pop()}</span>}
        <div className="dots">{t.steps.map((s, i) => <i key={i} title={s.t} className={i <= step ? 'on' : ''} />)}</div>
      </div>

      <div id="view-rec" className={(view === 'rec' ? '' : 'hidden-view') + (cdcOpen ? '' : ' cdc-off')}>
        <div className={'recmain' + (appOpen ? '' : ' app-off')}>
          <section className="panel pcol">
            <div className="seg">
              <button className={pview === 'victim' ? 'sel' : ''} onClick={() => setPview('victim')}>{t.victimTab}</button>
              <button className={pview === 'bank' ? 'sel' : ''} onClick={() => setPview('bank')}>{t.banksTab}</button>
            </div>
            <div className="pbody">
              {pview === 'victim'
                ? <Phone state={phoneState} victim={victim} root={scam?.lines[0]} kase={kase} vstage={vstage}
                    hops={kase?.trace ? (reveal.hop === Infinity ? kase.trace.rounds : Math.max(0, reveal.hop)) : 0}
                    blocked={blocked} recovered={recovered} refunds={refunds} closed={closed}
                    onReport={step === 1 && canNext ? next : undefined}
                    deal={step === 0} onDeal={step === 0 && canNext ? next : undefined}
                    onHome={closed ? () => { setPhoneHome(true); api.victim().then(setVictim).catch(() => {}) } : undefined} />
                : <Analysts kase={kase} shown={shownNis} deciding={step === 5 && !decided} rejects={rejects} busy={!!busy}
                    onToggle={(a, r) => setRejects(s => { const n = new Set(s); if (r) n.add(a); else n.delete(a); return n })}
                    onSend={sendDecisions} />}
            </div>
          </section>

          <MoneyTrail graph={graph} kase={kase} reveal={reveal} decided={decided} lastQuery={lastQuery} hopLabel={hopText(t, hopLabel)} onOpenSql={() => setSqlOpen(true)} coverRight={sqlOpen ? 430 : 0} />

          <section className={'panel drawer left' + (flowOpen ? ' open' : '')}>
            <div className="ph">{t.dataFlow}<span className="chip">{t.coordinatorView}</span><button className="x" onClick={() => setFlowOpen(false)}>✕</button></div>
            <FlowDiagram hot={S.hot} writeBack={!!S.wb} retention={retention} />
            <div className="flowstats">
              <div className="stat"><b>{num(rate, 1)}</b><small>{t.cdcRate}</small></div>
              <div className="stat"><b>{stats ? num(stats.pix_ledger.iceberg_only) : '–'}</b><small>{t.icebergOnly}</small></div>
            </div>
          </section>

          <SqlDrawer open={sqlOpen} onClose={() => setSqlOpen(false)} queries={queries} params={params} setParams={setParams}
            editable={step <= 3 && !kase?.nis.length && !busy} canRerun={step === 3 && !!kase && !busy} onRerun={() => void doTrace(params)} />
        </div>

        <div className="recfoot">
          <section className="panel cdc">
            <div className="ph">{t.cdcHeader}<span className="sp" /><span className="chip">{t.pipelines}</span></div>
            <Ticker events={tickerRows} isStory={isStory} />
          </section>
          <Scoreboard recoveryId={kase?.recovery_id ?? ''} contested={kase?.contested ?? 0} blocked={blocked} recovered={recovered}
            med1Pct={kase?.nis.length ? kase.summary.med1_pct : null} status={kase?.status ?? ''}
            analysisOn={step >= 5} refundOn={step === 6 || (step === 5 && decided)} />
        </div>
      </div>

      <div id="view-arch" className={(view === 'arch' ? '' : 'hidden-view') + (cdcOpen ? '' : ' cdc-off') + (compsOpen ? '' : ' comps-off')}>
        <section className="panel archmain">
          <div className="ph">{t.archLive}<span className="sp" /><span className="chip">{t.sameEvents}</span></div>
          <FlowDiagram big hot={S.hot} writeBack={!!S.wb} retention={retention} />
          <div className="flowstats" style={{ gridTemplateColumns: 'repeat(4,1fr)' }}>
            <div className="stat"><b>{num(rate, 1)}</b><small>{t.cdcRate}</small></div>
            <div className="stat"><b>{stats ? num(stats.pix_ledger.iceberg_only) : '–'}</b><small>{t.icebergOnlyLong}</small></div>
            <div className="stat"><b>{stats ? num(stats.pix_ledger.total) : '–'}</b><small>{t.ledgerTotal}</small></div>
            <div className="stat"><b>{retention}</b><small>{t.retention}</small></div>
          </div>
        </section>
        <section className="panel compsp">
          <div className="ph">{t.components}</div>
          <div className="comps">
            {COMPONENTS.map((c, k) => (
              <div key={k} className={'comp' + (c.ids.some(i => S.hot.includes(i)) ? ' hot' : '')}>
                <h4><i style={{ background: c.color }} />{t.comps[k].title}</h4>
                <ul>{t.comps[k].items.map((it, i) => <li key={i}>{it}</li>)}</ul>
              </div>
            ))}
          </div>
        </section>
        <section className="panel cdc">
          <div className="ph">{t.cdcEvents}</div>
          <Ticker events={tickerRows} isStory={isStory} />
        </section>
      </div>

      {!connected && <div className="offline">{t.offline}</div>}
    </>
  )
}

// The architecture tab's component cards; their titles and bullets are in i18n.tsx (t.comps).
const COMPONENTS = [
  { color: 'var(--aurora)', ids: ['pg_aurora', 'pg_vento', 'pg_cerrado'] },
  { color: 'var(--ni)', ids: ['cn_aurora', 'cn_vento', 'cn_cerrado'] },
  { color: '#f472b6', ids: ['t_ledger', 't_med'] },
  { color: 'var(--ice)', ids: ['ice'] },
  { color: '#f472b6', ids: ['sql'] },
  { color: 'var(--refund)', ids: ['ui'] },
]
