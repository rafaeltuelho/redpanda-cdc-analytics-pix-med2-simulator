// The hero: accounts as cards in three swimlanes, transfers as edges. What each card and edge
// shows comes from the case the engine returns; nothing here is scripted.

import { useEffect, useMemo, useRef } from 'react'
import { cdcBus } from '../api'
import { MULES, brl, bankByAccount, bankByIspb } from '../banks'
import { NODE_H, NODE_W, VIEW_W, particle, refundPath, type GEdge, type GNode, type Graph } from '../graph'
import { useI18n, type Dict } from '../i18n'
import type { Case, NI, QueryRecord, Score } from '../types'

export interface Reveal { hop: number; nis: number; refunds: number }

interface Props {
  graph: Graph
  kase: Case | null
  reveal: Reveal
  decided: boolean
  lastQuery: QueryRecord | null
  hopLabel: string
  onOpenSql: () => void
  /** Width in px of a drawer covering the panel's right edge; the graph gains that much room to scroll into view. */
  coverRight?: number
}

interface NodeView { cls: string[]; status: string; tag: string; badges: [string, string][]; tip: string }

export function MoneyTrail({ graph, kase, reveal, decided, lastQuery, hopLabel, onOpenSql, coverRight = 0 }: Props) {
  const { t, et, num } = useI18n()
  const edgeRefs = useRef(new Map<string, SVGPathElement>())
  const layer = useRef<SVGGElement>(null)
  const noise = useRef<SVGGElement>(null)
  const scroller = useRef<HTMLDivElement>(null)

  // The panel only scrolls sideways, so a plain mouse wheel scrolls it sideways too.
  useEffect(() => {
    const el = scroller.current
    if (!el) return
    const onWheel = (e: WheelEvent) => {
      if (el.scrollWidth <= el.clientWidth || Math.abs(e.deltaX) >= Math.abs(e.deltaY)) return
      e.preventDefault()
      el.scrollLeft += e.deltaY
    }
    el.addEventListener('wheel', onWheel, { passive: false })
    return () => el.removeEventListener('wheel', onWheel)
  }, [])

  const scores = useMemo(() => new Map((kase?.scores ?? []).map(s => [s.account_id, s])), [kase])
  const nisOrdered = useMemo(() => [...(kase?.nis ?? [])].sort((a, b) => a.priority - b.priority), [kase])
  const nis = useMemo(() => new Map(nisOrdered.slice(0, reveal.nis).map(n => [n.account_id, n])), [nisOrdered, reveal.nis])
  const refunded = useMemo(() => new Map(nisOrdered.filter(n => n.refunded > 0).slice(0, reveal.refunds).map(n => [n.account_id, n])), [nisOrdered, reveal.refunds])
  const traceShown = (e: GEdge) => !!e.traced && e.hop <= reveal.hop
  const nodeTraced = (n: GNode) => !!n.traced && n.hop <= reveal.hop + 1

  // Accounts cut off from the root: a rejected NI upstream (connected-branch rule).
  const disconnected = useMemo(() => {
    const off = new Set<string>()
    if (!decided) return off
    for (const n of kase?.nis ?? []) if (!n.connected) off.add(n.account_id)
    // Cash-outs and untraced accounts downstream of a disconnected account.
    let grew = true
    while (grew) {
      grew = false
      for (const e of graph.edges) if (off.has(e.src) && !off.has(e.dst) && !nis.get(e.dst)) { off.add(e.dst); grew = true }
    }
    return off
  }, [kase, decided, graph, nis])

  const view = (n: GNode): NodeView => {
    const v: NodeView = { cls: ['node'], status: '', tag: '', badges: [], tip: '' }
    const inbound = graph.edges.filter(e => e.dst === n.id)
    if (n.kind === 'victim') {
      v.cls.push('victim')
      v.status = t.victim
      v.tag = kase ? t.root : ''
      return v
    }
    const tr = n.traced
    const s: Score | undefined = scores.get(n.id)
    const ni: NI | undefined = nis.get(n.id)
    const rf = refunded.get(n.id)
    v.status = t.receivedAmt(brl(inbound.reduce((a, e) => a + e.amount, 0)))
    const rootDst = kase && graph.edges.find(e => e.id === kase.root_e2e_id)?.dst === n.id
    if ((tr && nodeTraced(n)) || rootDst) v.cls.push('tainted')
    if (tr && nodeTraced(n) && reveal.hop >= tr.hop) {
      const left = tr.taint_in - tr.taint_out
      const cashOut = graph.edges.some(e => e.src === n.id && e.traced?.state === 'cash_out')
      if (tr.stop === 'in_flight') v.status = t.inFlightNode
      else if (tr.taint_out === 0) v.status = t.atRest(brl(tr.taint_in))
      else if (cashOut) v.status = t.cashOutLeft(brl(left))
      else v.status = t.taintedLeft(brl(left))
      if (tr.stop === 'max_hops') v.status = t.maxHops(brl(tr.taint_in))
      if (tr.stop === 'max_transactions') v.status = t.maxTx(brl(tr.taint_in))
    }
    if (s) {
      v.badges.push(...historyBadges(s, t))
      v.tip = t.scoreTip(num(s.risk, 2), brl(s.taint_in), brl(s.score)) + '\n' + s.reasons.map(et).join('\n')
      if (s.prioritized) v.tag = `P${s.priority}`
      else { v.cls = v.cls.filter(c => c !== 'tainted'); v.cls.push('depri'); v.status = t.notPrioritized }
    }
    if (ni) {
      v.cls = v.cls.filter(c => c !== 'tainted')
      v.cls.push('blocked')
      v.status = t.blockedNode(brl(ni.blocked_at_block))
      if (decided && ni.decision === 'DISAGREED') {
        v.cls = v.cls.filter(c => c !== 'blocked')
        v.cls.push('rejected')
        v.status = t.niRejected
      } else if (decided) {
        v.badges.push([t.fraudMark, 'warn'])
        if (!ni.connected) { v.cls.push('disc'); v.status = t.markedDisc }
      }
      if (rf) {
        v.cls = v.cls.filter(c => c !== 'blocked')
        v.cls.push('refunded')
        v.status = t.refundedNode(brl(rf.refunded))
      } else if (ni.status === 'CLOSED' && reveal.refunds === Infinity && ni.connected && ni.decision === 'AGREED') {
        v.status = t.closedNothing
      }
    }
    if (disconnected.has(n.id) && !v.cls.includes('disc') && !v.cls.includes('rejected')) v.cls.push('disc')
    return v
  }

  const edgeView = (e: GEdge) => {
    const cls = ['edge']
    const lcls = ['elabel']
    let label = brl(e.amount)
    const isRoot = kase && e.id === kase.root_e2e_id
    if (traceShown(e) || isRoot) {
      const tr = e.traced
      if (tr?.state === 'in_flight') { cls.push('inflight'); label = t.inFlightEdge(brl(tr.taint)) }
      else { cls.push('tainted'); lcls.push('tainted') }
      if (tr && tr.taint < tr.amount && tr.state !== 'in_flight') label = t.partOf(brl(tr.taint), brl(tr.amount))
      const s = scores.get(e.dst)
      if (s && !s.prioritized) { cls.splice(cls.indexOf('tainted'), 1, 'depri'); lcls.splice(lcls.indexOf('tainted'), 1, 'depri') }
    }
    if (disconnected.has(e.dst) || disconnected.has(e.src)) { cls.push('disc'); lcls.push('disc') }
    return { cls: cls.join(' '), lcls: lcls.join(' '), label }
  }

  // Particles: the scam's newest transfer (grey), each traced hop (red), each refund (green).
  const lastScam = graph.edges.length
  useEffect(() => {
    const e = graph.edges[lastScam - 1]
    const p = e && edgeRefs.current.get(e.id)
    if (p && layer.current && !e.traced) particle(layer.current, p, '#cbd5e1', 800, 3.5)
  }, [lastScam]) // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => {
    if (!layer.current || reveal.hop === Infinity) return
    for (const e of graph.edges) {
      const p = edgeRefs.current.get(e.id)
      if (p && e.traced && e.hop === reveal.hop) particle(layer.current, p, '#ff4d5e', 700, 3.5)
    }
  }, [reveal.hop]) // eslint-disable-line react-hooks/exhaustive-deps
  const refundList = [...refunded.values()]
  const victim = graph.victim ? graph.nodes.get(graph.victim) : undefined
  useEffect(() => {
    if (!layer.current || reveal.refunds === Infinity || !reveal.refunds) return
    const n = refundList[refundList.length - 1]
    const p = n && document.getElementById('refund-' + n.account_id) as SVGPathElement | null
    if (p) particle(layer.current, p, '#4ade80', 900, 4)
  }, [reveal.refunds]) // eslint-disable-line react-hooks/exhaustive-deps

  // Background traffic: each real CDC debit leg draws a faint arc from the payer's lane to the
  // payee's, so a Pix between banks crosses lanes and a book transfer stays inside one.
  const dots = useMemo(() => graph.lanes.flatMap(l => Array.from({ length: 11 }, (_, i) => ({
    bank: l.bank.code, x: 30 + ((i * 83 + l.y0 * 7) % 900), y: l.y0 + 34 + ((i * 37 + l.y0) % Math.max(20, l.y1 - l.y0 - 44)),
  }))), [graph.lanes])
  useEffect(() => cdcBus.on(e => {
    if (e.topic !== 'pix_ledger' || e.direction !== 'DEBIT' || !noise.current || !layer.current || document.hidden) return
    const pick = (code: string) => {
      const ds = dots.filter(d => d.bank === code)
      return ds[Math.floor(Math.random() * ds.length)]
    }
    const a = pick(bankByIspb(e.ispb).code)
    const b = pick(e.counterparty_acct ? bankByAccount(e.counterparty_acct).code : bankByIspb(e.ispb).code)
    if (!a || !b || a === b) return
    const p = document.createElementNS('http://www.w3.org/2000/svg', 'path')
    // Inside one lane the arc bows upward; across lanes it bows sideways.
    const sameLane = a.bank === b.bank
    const cx = (a.x + b.x) / 2 + (sameLane ? 0 : 60)
    const cy = sameLane ? Math.min(a.y, b.y) - 30 : (a.y + b.y) / 2
    p.setAttribute('d', `M${a.x},${a.y} Q${cx},${cy} ${b.x},${b.y}`)
    p.setAttribute('class', 'nline')
    noise.current.appendChild(p)
    particle(layer.current, p, '#6b7a99', 900, 2).then(() => p.remove())
  }), [dots])

  return (
    <section className="panel">
      <div className="ph">{t.moneyTrail}<span className="sp" />
        <span className="chip" id="lastq" title={t.openSql} onClick={onOpenSql}>
          {lastQuery ? `SQL · ${et(lastQuery.title)} · ${Math.round(lastQuery.ms)} ms` : t.noQueries}
        </span>
        <span className="chip">{hopLabel}</span>
      </div>
      <div className="gscroll" ref={scroller}>
      <div className="gin" style={{ '--cover': coverRight + 'px' } as React.CSSProperties}>
      <svg id="graph" viewBox={`0 0 ${VIEW_W} ${graph.height}`} preserveAspectRatio="xMidYMid meet">
        {graph.lanes.map((l, i) => (
          <g className="lane" key={l.bank.code}>
            <rect x={0} y={l.y0 + 2} width={VIEW_W} height={l.y1 - l.y0 - 4} rx={10} style={i % 2 ? { fill: '#0d1420' } : undefined} />
            <rect x={0} y={l.y0 + 2} width={3} height={l.y1 - l.y0 - 4} fill={l.bank.hex} />
            <text x={14} y={l.y0 + 21} fill={l.bank.hex}>{l.bank.name.toUpperCase()}</text>
            <text x={22 + l.bank.name.length * 8.6} y={l.y0 + 21} className="isp">ISPB {l.bank.ispb}</text>
          </g>
        ))}
        <g className="noise" ref={noise}>{dots.map((d, i) => <circle key={i} cx={d.x} cy={d.y} r={2.2} />)}</g>
        <g>{graph.edges.map(e => {
          const v = edgeView(e)
          return <path key={e.id} d={e.d} className={v.cls} ref={p => { if (p) edgeRefs.current.set(e.id, p); else edgeRefs.current.delete(e.id) }} />
        })}</g>
        <g>{graph.edges.map(e => {
          const v = edgeView(e)
          const w = Math.max(68, v.label.length * 6.5 + 16)
          return (
            <g key={e.id} className={v.lcls} transform={`translate(${e.mid[0]},${e.mid[1]})`}>
              <rect x={-w / 2} y={-9} width={w} height={18} rx={9} />
              <text y={3.5} textAnchor="middle">{v.label}</text>
            </g>
          )
        })}</g>
        <g>{[...graph.nodes.values()].map(n => n.kind === 'cash'
          ? (
            <g key={n.id} className={'cash node' + (disconnected.has(n.id) ? ' disc' : '')} transform={`translate(${n.x},${n.y})`}>
              <circle r={24} />{t.cash.map((w, i) => <text key={i} y={t.cash.length === 1 ? 4 : i ? 10 : -2}>{w}</text>)}
            </g>
          )
          : <NodeCard key={n.id} n={n} v={view(n)} />)}</g>
        <g>{victim && refundList.map(n => {
          const g = graph.nodes.get(n.account_id)
          return g ? <path key={n.account_id} id={'refund-' + n.account_id} d={refundPath(g, victim)} className="edge refund" /> : null
        })}</g>
        <g ref={layer} />
      </svg>
      </div>
      </div>
      <div className="legend">
        <span><i style={{ borderColor: '#46557a' }} />{t.legend.pix}</span>
        <span><i style={{ borderColor: 'var(--taint)' }} />{t.legend.traced}</span>
        <span><i style={{ borderColor: 'var(--taint)', borderTopStyle: 'dashed' }} />{t.legend.inFlight}</span>
        <span><i style={{ borderColor: '#3a465f', borderTopStyle: 'dotted' }} />{t.legend.depri}</span>
        <span><i style={{ borderColor: 'var(--ni)' }} />{t.legend.blocked}</span>
        <span><i style={{ borderColor: 'var(--refund)', borderTopStyle: 'dashed' }} />{t.legend.refund}</span>
        {kase?.scores.length ? <span className="note">{t.legend.hover}</span> : null}
      </div>
    </section>
  )
}

function NodeCard({ n, v }: { n: GNode; v: NodeView }) {
  // Badges wrap onto a second row when they don't fit under the card.
  let x = 0, row = 0
  const placed = v.badges.map(([text, kind]) => {
    const w = text.length * 5.3 + 14
    if (x + w > NODE_W + 60) { x = 0; row++ }
    const at = { text, kind, x, y: row * 19, w }
    x += w + 4
    return at
  })
  return (
    <g className={v.cls.join(' ')} transform={`translate(${n.x},${n.y})`}>
      {v.tip && <title>{v.tip}</title>}
      <rect x={-NODE_W / 2} y={-NODE_H / 2} width={NODE_W} height={NODE_H} rx={9} className="card" />
      <rect x={-NODE_W / 2 + 1} y={-NODE_H / 2 + 8} width={3} height={NODE_H - 16} rx={1.5} fill={n.bank.hex} />
      {MULES[n.id] && <g className="mule" transform={`translate(${-NODE_W / 2 + 10},${-NODE_H / 2 - 9})`}>
        <rect width={30} height={17} rx={8.5} /><text x={15} y={12.5} textAnchor="middle">{MULES[n.id]}</text></g>}
      <text x={-NODE_W / 2 + 12} y={-5} className="nid">{n.id}</text>
      <text x={-NODE_W / 2 + 12} y={13} className="nst">{v.status}</text>
      <text x={NODE_W / 2 - 9} y={-5} className="ntag" textAnchor="end">{v.tag}</text>
      <g transform={`translate(${-NODE_W / 2},${NODE_H / 2 + 5})`}>
        {placed.map(b => (
          <g key={b.text} className={'badge ' + b.kind} transform={`translate(${b.x},${b.y})`}>
            <rect width={b.w} height={16} rx={8} /><text x={7} y={11.5}>{b.text}</text>
          </g>
        ))}
      </g>
    </g>
  )
}

/** Short badges for the history signals the score used (design §5.1). */
function historyBadges(s: Score, t: Dict): [string, string][] {
  const g = s.signals, out: [string, string][] = []
  const age = g.age_days
  if (age !== null && age < 90) out.push([t.badge.age(age), 'hist'])
  if (age !== null && age < 60 && g.senders_90d >= 10) out.push([t.badge.senders(g.inbound_90d, g.senders_90d), 'hist'])
  if (g.kyc_tier === 1) out.push([t.badge.kyc1, 'hist'])
  if (g.kyc_tier === 3 && age !== null && age >= 730) out.push([t.badge.business(Math.floor(age / 365)), 'hist'])
  if (g.prior_marks) out.push([t.badge.marked(g.last_mark_days ?? 0), 'warn'])
  return out
}
