// The data-flow diagram: bank Postgres → Connect → topics → Iceberg / Redpanda SQL → console,
// with the write-back path. Every particle is a real CDC record the ticker read back through SQL.

import { useEffect, useRef } from 'react'
import { cdcBus, writeBackBus } from '../api'
import { BANKS, bankByIspb, type BankCode } from '../banks'
import { particle } from '../graph'
import { useI18n, type Dict } from '../i18n'

const NS = 'http://www.w3.org/2000/svg'
const CODES: BankCode[] = ['aurora', 'vento', 'cerrado']
type P = Record<string, [number, number]>
type Boxes = Record<string, [string, string, number, number]>

function el(tag: string, attrs: Record<string, string | number>, parent?: Element) {
  const e = document.createElementNS(NS, tag)
  for (const k in attrs) e.setAttribute(k, String(attrs[k]))
  parent?.appendChild(e)
  return e
}

const MINI_P: P = {
  pg_aurora: [55, 40], pg_vento: [145, 40], pg_cerrado: [235, 40], cn_aurora: [55, 122], cn_vento: [145, 122], cn_cerrado: [235, 122],
  t_ledger: [95, 210], t_med: [195, 210], ice: [75, 305], sql: [195, 335], ui: [145, 430],
}
const miniBoxes = (f: Dict['flowText']): Boxes => ({
  pg_aurora: ['Aurora', f.postgres, 72, 34], pg_vento: ['Vento', f.postgres, 72, 34], pg_cerrado: ['Cerrado', f.postgres, 72, 34],
  cn_aurora: ['Connect', 'postgres_cdc', 72, 34], cn_vento: ['Connect', 'postgres_cdc', 72, 34], cn_cerrado: ['Connect', 'postgres_cdc', 72, 34],
  t_ledger: ['pix_ledger', f.topic, 84, 34], t_med: ['med_events', f.topic, 84, 34], ice: ['Iceberg', 'S3 · Glue REST', 96, 40],
  sql: ['Redpanda SQL', f.liveHistory, 104, 40], ui: [f.console, 'FastAPI · React', 96, 36],
})
const BIG_P: P = {
  pg_aurora: [100, 120], pg_vento: [100, 280], pg_cerrado: [100, 440], cn_aurora: [335, 120], cn_vento: [335, 280], cn_cerrado: [335, 440],
  t_ledger: [575, 200], t_med: [575, 360], sql: [805, 280], ice: [805, 465], ui: [1010, 280],
}
const bigBoxes = (retention: string, f: Dict['flowText']): Boxes => ({
  pg_aurora: ['Banco Aurora', f.ledger, 150, 62], pg_vento: ['Fintech Vento', f.ledger, 150, 62], pg_cerrado: ['Banco Cerrado', f.ledger, 150, 62],
  cn_aurora: ['Connect · aurora', f.connectSub, 176, 62], cn_vento: ['Connect · vento', f.connectSub, 176, 62], cn_cerrado: ['Connect · cerrado', f.connectSub, 176, 62],
  t_ledger: ['pix_ledger', f.icebergOn(retention), 160, 58], t_med: ['med_events', f.icebergOn(retention), 160, 58],
  sql: ['Redpanda SQL', f.sqlSub, 196, 64], ice: [f.iceTables, 'S3 Parquet · Glue REST', 180, 62], ui: [f.console, 'FastAPI · React', 140, 62],
})

export function FlowDiagram({ big, hot, writeBack, retention }: { big?: boolean; hot: string[]; writeBack: boolean; retention: string }) {
  const { t } = useI18n()
  const f = t.flowText
  const svgRef = useRef<SVGSVGElement>(null)
  const api = useRef<{ hot: (ids: string[]) => void; wb: (on: boolean) => void } | null>(null)

  useEffect(() => {
    const svg = svgRef.current!
    svg.innerHTML = ''
    const P = big ? BIG_P : MINI_P
    const boxes = big ? bigBoxes(retention, f) : miniBoxes(f)
    const wbD = big
      ? (b: BankCode) => `M1010,311 L1010,548 L28,548 L28,${P['pg_' + b][1]} L25,${P['pg_' + b][1]}`
      : (b: BankCode) => `M193,430 L280,430 L280,12 L${P['pg_' + b][0]},12 L${P['pg_' + b][0]},23`
    const fl = (a: string, b: string, cls = 'fline') => el('path', { d: `M${P[a]} L${P[b]}`, class: cls }, svg)
    if (big) {
      // Who runs what: the banks run their ledgers and Connect pipelines; the topics, Iceberg and
      // Redpanda SQL stand in for BCB's shared layer.
      const zone = (x: number, w: number, cls: string, label: string, labelX = x + w / 2) => {
        el('rect', { x, y: 62, width: w, height: 452, rx: 14, class: 'zone ' + cls }, svg)
        el('text', { x: labelX, y: 504, class: 'zonelabel ' + cls }, svg).textContent = label
      }
      zone(14, 434, 'banks', f.zoneBanks)
      zone(478, 434, 'bcb', f.zoneBcb, 575)   // label under the topics, clear of the Iceberg box
      ;[100, 335, 575, 805, 1010].forEach((x, i) => { el('text', { x, y: 40, class: 'colhead' }, svg).textContent = f.cols[i] })
      el('text', { x: 520, y: 564, class: 'cap', fill: '#22d3ee' }, svg).textContent = f.writeBack
    }
    CODES.forEach(b => { fl('pg_' + b, 'cn_' + b); fl('cn_' + b, 't_ledger'); fl('cn_' + b, 't_med') })
    fl('t_ledger', 'ice', 'fline ice'); fl('t_med', 'ice', 'fline ice'); fl('ice', 'sql', 'fline ice')
    fl('t_ledger', 'sql'); fl('t_med', 'sql'); fl('sql', 'ui')
    const wb = {} as Record<BankCode, SVGPathElement>
    CODES.forEach(b => { wb[b] = el('path', { d: wbD(b), class: 'fline wb' }, svg) as SVGPathElement })
    const G: Record<string, Element> = {}
    for (const id in boxes) {
      const [label, sub, w, h] = boxes[id]
      const [x, y] = P[id]
      const g = el('g', { class: 'fbox' }, svg)
      const r = el('rect', { x: x - w / 2, y: y - h / 2, width: w, height: h, rx: 9 }, g)
      const db = big && id.startsWith('pg_')   // the big view's bank ledgers get a database icon
      const tx = db ? x + 12 : x
      el('text', { x: tx, y: sub ? y - 3 : y + 4 }, g).textContent = label
      if (sub) el('text', { x: tx, y: y + (h > 50 ? 15 : 10), class: 'sub' }, g).textContent = sub
      if (id.startsWith('pg_')) (r as SVGElement).style.stroke = BANKS[id.slice(3) as BankCode].hex + '99'
      if (db) {
        // A cylinder: top ellipse, sides with two bands, 18 wide and 24 tall.
        const cx = x - w / 2 + 22, top = y - 12, rx = 9, ry = 3.2, hgt = 24
        const ic = el('g', { class: 'dbicon' }, g) as SVGElement
        ic.style.stroke = BANKS[id.slice(3) as BankCode].hex
        el('ellipse', { cx, cy: top, rx, ry }, ic)
        el('path', { d: `M${cx - rx},${top} V${top + hgt} A${rx},${ry} 0 0 0 ${cx + rx},${top + hgt} V${top}` }, ic)
        for (const k of [1, 2]) el('path', { d: `M${cx - rx},${top + k * hgt / 3} A${rx},${ry} 0 0 0 ${cx + rx},${top + k * hgt / 3}` }, ic)
      }
      G[id] = g
    }
    const layer = el('g', {}, svg) as SVGGElement
    const routes: Record<string, SVGPathElement> = {}
    const route = (pts: string[]) => {
      const k = pts.join()
      return routes[k] ??= el('path', { d: 'M' + pts.map(p => P[p]).join(' L'), fill: 'none', stroke: 'none' }, svg) as SVGPathElement
    }
    // Cap the particles per second so a burst of CDC records doesn't flood the diagram.
    let budget = 0, last = performance.now()
    const offCdc = cdcBus.on(e => {
      if (document.hidden || !svg.isConnected || svg.getBoundingClientRect().width === 0) return
      const now = performance.now()
      budget = Math.min(8, budget + (now - last) / 250)
      last = now
      if (budget < 1) return
      budget -= 1
      const bank = bankByIspb(e.ispb).code
      const t = e.topic === 'pix_ledger' ? 't_ledger' : 't_med'
      particle(layer, route(['pg_' + bank, 'cn_' + bank, t, 'sql', 'ui']), BANKS[bank].hex, big ? 1800 : 1400, big ? 3.6 : 2.6)
      if (Math.random() < 0.35) particle(layer, route([t, 'ice']), '#818cf8', big ? 1100 : 900, big ? 3 : 2.2)
    })
    const offWb = writeBackBus.on(b => {
      if (!svg.isConnected || svg.getBoundingClientRect().width === 0) return
      const p = wb[b as BankCode]
      if (p) particle(layer, p, '#22d3ee', big ? 1100 : 700, big ? 4 : 3)
    })
    api.current = {
      hot: ids => { for (const id in G) G[id].classList.toggle('hot', ids.includes(id)) },
      wb: on => Object.values(wb).forEach(p => p.classList.toggle('hot', on)),
    }
    return () => { offCdc(); offWb() }
  }, [big, retention, f])

  useEffect(() => { api.current?.hot(hot) }, [hot, big, retention, f])
  useEffect(() => { api.current?.wb(writeBack) }, [writeBack, big, retention, f])

  return <svg ref={svgRef} className={'flow' + (big ? ' big' : '')} viewBox={big ? '0 0 1100 570' : '0 0 290 470'} preserveAspectRatio="xMidYMid meet" />
}
