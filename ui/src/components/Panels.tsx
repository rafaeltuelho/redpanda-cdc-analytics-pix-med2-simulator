// CDC ticker, scoreboard and the Redpanda SQL query inspector.

import { useEffect, useRef, useState } from 'react'
import { bankByIspb, brl, hhmmss, shortE2e } from '../banks'
import { MED_STAGES, useI18n, type Dict } from '../i18n'
import type { CdcEvent, QueryRecord, TraceParams } from '../types'

/** Copies a statement, with its parameters filled in and a closing semicolon, ready for psql. */
function CopySql({ sql }: { sql: string }) {
  const { t } = useI18n()
  const [state, setState] = useState<'idle' | 'copied' | 'failed'>('idle')
  const copy = async () => {
    const text = sql.trimEnd().endsWith(';') ? sql : sql.trimEnd() + ';'
    try {
      await navigator.clipboard.writeText(text)
      setState('copied')
    } catch {
      setState('failed')
    }
    setTimeout(() => setState('idle'), 1500)
  }
  return (
    <button className={'copy' + (state === 'copied' ? ' done' : '')} title={t.copyTitle} onClick={copy}>
      {state === 'copied' ? t.copied : state === 'failed' ? t.copyFailed : t.copy}
    </button>
  )
}

export function cdcDetail(e: CdcEvent, t: Dict): string {
  const f = t.cdcFields
  if (e.table === 'ledger_entries') {
    const what = e.entry_type === 'PIX' ? shortE2e(e.end_to_end_id) : e.entry_type
    return `${e.direction} ${brl(e.amount_cents ?? 0)} ${e.account_id} ${what}${e.recovery_id ? ' ' + e.recovery_id : ''}`
  }
  if (e.table === 'funds_recoveries')
    return `${e.recovery_id} ${e.status} ${f.contested}=${brl(e.contested_cents ?? 0)} ${f.recovered}=${brl(e.recovered_cents ?? 0)}`
  return `${e.ni_id} ${e.account_id} ${e.status} ${f.amount}=${brl(e.infraction_amount_cents ?? 0)} ${f.blocked}=${brl(e.blocked_cents ?? 0)}`
}

export function Ticker({ events, isStory }: { events: CdcEvent[]; isStory: (e: CdcEvent) => boolean }) {
  const { t } = useI18n()
  return (
    <div className="ticker">
      {events.map(e => {
        const b = bankByIspb(e.ispb)
        const op = e.cdc_op.toUpperCase()
        return (
          <div key={`${e.topic}:${e.p}:${e.o}`} className={'tr' + (isStory(e) ? '' : ' noise')}>
            <span style={{ color: 'var(--dim)' }}>{hhmmss(e.ts)}</span>
            <span className="b" style={{ color: b.hex }}>{b.code}</span>
            <span className={'op-' + (op === 'READ' ? 'INSERT' : op)}>{op}</span>
            <span>{e.table}</span>
            <span style={{ color: 'var(--muted)', overflow: 'hidden', whiteSpace: 'nowrap', textOverflow: 'ellipsis' }}>{cdcDetail(e, t)}</span>
          </div>
        )
      })}
      {!events.length && <div className="empty">{t.waitingCdc}</div>}
    </div>
  )
}

/** Animated number: counts toward the target. */
export function useCountUp(target: number, ms = 600): number {
  const [v, setV] = useState(target)
  const from = useRef(target)
  useEffect(() => {
    const start = from.current, t0 = performance.now()
    let raf = 0
    const f = (t: number) => {
      const k = Math.min(1, (t - t0) / ms)
      const x = start + (target - start) * k
      from.current = x
      setV(x)
      if (k < 1) raf = requestAnimationFrame(f)
    }
    raf = requestAnimationFrame(f)
    return () => cancelAnimationFrame(raf)
  }, [target, ms])
  return v
}

interface ScoreProps {
  recoveryId: string
  contested: number
  blocked: number
  recovered: number
  med1Pct: number | null
  status: string
  analysisOn: boolean
  refundOn: boolean
}

export function Scoreboard(p: ScoreProps) {
  const { t } = useI18n()
  const blocked = useCountUp(p.blocked), recovered = useCountUp(p.recovered)
  const pct = p.contested ? (recovered / p.contested) * 100 : 0
  return (
    <section className="panel">
      <div className="ph">{t.scoreboard}<span className="sp" />
        <span className={'timer' + (p.analysisOn ? ' on' : '')}>Análise ≤ 7 d</span>
        <span className={'timer' + (p.refundOn ? ' on' : '')}>Devolução ≤ 72 h</span>
        {p.recoveryId && <span className="chip recid" title={t.recoveryIdTitle}>{p.recoveryId}</span>}
        <span className="chip">{p.status || '–'}</span></div>
      <div className="score">
        <div className="kpi"><small>{t.contested}</small><b>{brl(p.contested)}</b></div>
        <div className="kpi blk"><small>{t.blocked}</small><b>{brl(blocked)}</b></div>
        <div className="kpi rec"><small>{t.recovered}</small><b>{brl(recovered)}</b></div>
      </div>
      <div className="bar">
        <div className="track"><div className="fill" style={{ width: pct + '%' }} /></div>
        {p.med1Pct !== null && <div className="mk" style={{ left: p.med1Pct + '%' }}><span>{t.med1Here(Math.round(p.med1Pct))}</span></div>}
        <span className="pct">{Math.round(pct)}%</span>
      </div>
    </section>
  )
}

const hl = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;')
  .replace(/(--[^\n]*)/g, '<span class="c">$1</span>').replace(/('[^']*')/g, '<span class="s">$1</span>')
  .replace(/\b(SELECT|FROM|WHERE|AND|OR|JOIN|LEFT|ON|IN|AS|GROUP BY|ORDER BY|SUM|COUNT|DISTINCT|CASE|WHEN|THEN|ELSE|END|INTERVAL|NOW|MIN|MAX|COALESCE|ANY|LIMIT)\b/g, '<span class="k">$1</span>')
  .replace(/\b(\d{3,})\b/g, '<span class="n">$1</span>')

interface SqlProps {
  open: boolean
  onClose: () => void
  queries: QueryRecord[]
  params: TraceParams
  setParams: (p: TraceParams) => void
  editable: boolean
  canRerun: boolean
  onRerun: () => void
}

export function SqlDrawer(p: SqlProps) {
  const { t, et } = useI18n()
  const field = (label: string, value: number, unit: string, set: (n: number) => void) => (
    <label className="param"><small>{label}</small>
      <span style={{ display: 'flex', gap: 4, alignItems: 'baseline' }}>
        {unit === 'R$' && <span className="unit">R$</span>}
        <input type="number" min={0} value={value} disabled={!p.editable} onChange={e => set(Math.max(0, Math.round(+e.target.value)))} />
        {unit !== 'R$' && <span className="unit">{unit}</span>}
      </span></label>
  )
  const P = p.params
  return (
    <section className={'panel drawer right' + (p.open ? ' open' : '')}>
      <div className="ph">{t.inspector}<span className="chip">{t.interactive}</span><button className="x" onClick={p.onClose}>✕</button></div>
      <div className="params">
        {field('MinTransactionAmount', P.min_transaction_amount / 100, 'R$', n => p.setParams({ ...P, min_transaction_amount: n * 100 }))}
        {field('MaxTransactions', P.max_transactions, '', n => p.setParams({ ...P, max_transactions: n }))}
        {field('HopWindow', P.hop_window_s / 3600, 'h', n => p.setParams({ ...P, hop_window_s: n * 3600 }))}
        {field('MaxHops', P.max_hops, '', n => p.setParams({ ...P, max_hops: n }))}
        {p.canRerun && <button className="rerun" onClick={p.onRerun}>{t.rerun}</button>}
      </div>
      <div id="queries">
        {p.queries.length ? [...p.queries].reverse().slice(0, 80).map(q => (
          <div className="q" key={q.seq}>
            <div className="qh"><b>{et(q.title)}</b><span className="sp" />
              <span className="chip ms">{Math.round(q.ms)} ms</span><span className="chip">{t.rows(q.rows)}</span>
              <CopySql sql={q.sql} /></div>
            <pre dangerouslySetInnerHTML={{ __html: hl(q.sql) }} />
            {q.error && <div className="qerr">{q.error}</div>}
            <div className="qm">
              {q.stage && <span className="chip stage" title={q.stage}>{t.stages[MED_STAGES.indexOf(q.stage)] ?? q.stage}</span>}
              {/pix_ledger/.test(q.sql) && <span className="chip ice">{t.liveIceberg('pix_ledger')}</span>}
              {/med_events/.test(q.sql) && <span className="chip ice">{t.liveIceberg('med_events')}</span>}
              <span className="chip">#{q.seq} · {hhmmss(q.at)}</span>
            </div>
          </div>
        )) : <div className="empty">{t.queriesEmpty}</div>}
      </div>
    </section>
  )
}
