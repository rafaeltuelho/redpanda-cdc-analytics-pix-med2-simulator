// The money trail's graph: the scam's transfers as the presenter saw them happen, overlaid with
// what the engine traced. Laid out in three swimlanes (one per institution), one column per hop.

import { BANKS, bankByAccount, bankByIspb, type Bank } from './banks'
import type { ScamHop, TEdge, TNode, Trace } from './types'

export const VIEW_W = 960
export const NODE_W = 144
export const NODE_H = 52
const LANE_HEAD = 44   // lane title row
const ROW = 84         // card + two rows of badges
const X0 = 95

export interface GNode {
  id: string           // account ID, or "cash:<e2e>" for a cash-out
  bank: Bank
  kind: 'victim' | 'account' | 'cash'
  hop: number
  x: number
  y: number
  traced?: TNode
}

export interface GEdge {
  id: string           // the transfer's end-to-end ID
  src: string
  dst: string
  amount: number
  hop: number          // 0 = the root transaction
  traced?: TEdge
  d: string            // SVG path
  mid: [number, number]
}

export interface Lane { bank: Bank; y0: number; y1: number }

export interface Graph {
  nodes: Map<string, GNode>
  edges: GEdge[]
  lanes: Lane[]
  height: number
  victim?: string
}

const nodeId = (n: TNode) => (n.kind === 'cash_out' ? n.key : n.account_id)

export function buildGraph(scam: ScamHop[], trace: Trace | null): Graph {
  const nodes = new Map<string, GNode>()
  const edges = new Map<string, GEdge>()
  const add = (id: string, bank: Bank, kind: GNode['kind'], hop: number) => {
    const n = nodes.get(id)
    if (!n) nodes.set(id, { id, bank, kind, hop, x: 0, y: 0 })
    else if (hop < n.hop) n.hop = hop
    return nodes.get(id)!
  }
  const edge = (id: string, src: string, dst: string, amount: number, hop: number) => {
    if (!edges.has(id)) edges.set(id, { id, src, dst, amount, hop, d: '', mid: [0, 0] })
    return edges.get(id)!
  }

  // What happened (the scam's hops, as the simulator played them).
  const victim = scam[0]?.payer
  if (victim) add(victim, bankByAccount(victim), 'victim', 0)
  for (const h of scam) {
    const src = nodes.get(h.payer) ?? add(h.payer, bankByAccount(h.payer), 'account', 1)
    const cash = h.payee === 'CASH'
    const dst = cash ? `cash:${h.e2e}` : h.payee
    add(dst, cash ? src.bank : bankByAccount(h.payee), cash ? 'cash' : 'account', src.hop + 1)
    edge(h.e2e, h.payer, dst, h.amount, src.hop)
  }

  // What the engine traced.
  if (trace) {
    const byKey = new Map(trace.nodes.map(n => [n.key, n]))
    for (const n of trace.nodes) {
      const g = add(nodeId(n), bankByIspb(n.ispb), n.kind === 'victim' ? 'victim' : n.kind === 'cash_out' ? 'cash' : 'account', n.hop)
      g.hop = n.hop
      g.traced = n
    }
    for (const e of trace.edges) {
      const g = edge(e.e2e, nodeId(byKey.get(e.src)!), nodeId(byKey.get(e.dst)!), e.amount, e.hop)
      g.traced = e
      g.hop = e.hop
    }
  }

  // Columns by hop; rows inside each lane in order of appearance.
  const maxHop = Math.max(4, ...[...nodes.values()].map(n => n.hop))
  const colW = (VIEW_W - X0 - 55) / maxHop
  const groups = new Map<string, GNode[]>()
  for (const n of nodes.values()) {
    const k = `${n.bank.code}:${n.hop}`
    groups.set(k, [...(groups.get(k) ?? []), n])
  }
  const lanes: Lane[] = []
  let y = 6
  for (const bank of [BANKS.aurora, BANKS.vento, BANKS.cerrado]) {
    const rows = Math.max(1, ...[...groups.entries()].filter(([k]) => k.startsWith(bank.code + ':')).map(([, v]) => v.length))
    const h = Math.max(140, LANE_HEAD + rows * ROW + 8)
    lanes.push({ bank, y0: y, y1: y + h })
    for (const [k, list] of groups) {
      if (!k.startsWith(bank.code + ':')) continue
      list.forEach((n, i) => {
        n.x = X0 + n.hop * colW
        n.y = y + LANE_HEAD + NODE_H / 2 + i * ROW + (rows - list.length) * ROW / 2
      })
    }
    y += h
  }

  const g: Graph = { nodes, edges: [...edges.values()], lanes, height: y + 6, victim }
  for (const e of g.edges) {
    const s = nodes.get(e.src)!, t = nodes.get(e.dst)!
    const [x1, y1] = anchor(s, 'out'), [x2, y2] = anchor(t, 'in')
    const dx = Math.max(40, (x2 - x1) * 0.5)
    e.d = `M${x1},${y1} C${x1 + dx},${y1} ${x2 - dx},${y2} ${x2},${y2}`
    e.mid = bezierMid(x1, y1, x1 + dx, y1, x2 - dx, y2, x2, y2)
  }
  return g
}

function anchor(n: GNode, side: 'in' | 'out'): [number, number] {
  if (n.kind === 'cash') return [n.x + (side === 'in' ? -24 : 24), n.y]
  return [n.x + (side === 'out' ? NODE_W / 2 : -NODE_W / 2), n.y]
}

function bezierMid(x0: number, y0: number, x1: number, y1: number, x2: number, y2: number, x3: number, y3: number): [number, number] {
  const t = 0.5, u = 1 - t
  return [
    u ** 3 * x0 + 3 * u * u * t * x1 + 3 * u * t * t * x2 + t ** 3 * x3,
    u ** 3 * y0 + 3 * u * u * t * y1 + 3 * u * t * t * y2 + t ** 3 * y3,
  ]
}

/** Path of a refund: from the mule's card back over the top to the victim. */
export function refundPath(from: GNode, victim: GNode): string {
  return `M${from.x},${from.y - NODE_H / 2} C${from.x},-20 ${victim.x + 50},-20 ${victim.x + 50},${victim.y - NODE_H / 2}`
}

/** Animate a dot along a path; resolves when it arrives. */
export function particle(layer: SVGGElement, path: SVGPathElement, color: string, dur = 900, r = 3.2): Promise<void> {
  return new Promise(res => {
    const c = document.createElementNS('http://www.w3.org/2000/svg', 'circle')
    c.setAttribute('r', String(r))
    c.setAttribute('fill', color)
    c.setAttribute('style', `filter:drop-shadow(0 0 4px ${color})`)
    layer.appendChild(c)
    const L = path.getTotalLength()
    const t0 = performance.now()
    const f = (t: number) => {
      const k = Math.min(1, (t - t0) / dur)
      const p = path.getPointAtLength(L * k)
      c.setAttribute('cx', String(p.x))
      c.setAttribute('cy', String(p.y))
      if (k < 1) requestAnimationFrame(f)
      else { c.remove(); res() }
    }
    requestAnimationFrame(f)
  })
}
