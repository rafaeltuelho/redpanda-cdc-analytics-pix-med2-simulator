// Shapes the engine's API returns (app/med2/recovery.py, trace.py, priority.py, story.py).
// Amounts are integer centavos.

export interface TraceParams {
  min_transaction_amount: number
  max_transactions: number
  hop_window_s: number
  max_hops: number
}

export interface TNode {
  key: string
  ispb: string
  account_id: string
  kind: 'victim' | 'account' | 'cash_out'
  hop: number
  institution: string
  taint_in: number
  taint_out: number
  arrived_at: string | null
  kyc_tier: number | null
  opened_at: string | null
  stop: string
}

export interface TEdge {
  e2e: string
  src: string
  dst: string
  amount: number
  taint: number
  entry_type: string
  hop: number
  debited_at: string
  credited_at: string | null
  state: 'settled' | 'in_flight' | 'cash_out'
}

export interface Trace {
  params: TraceParams
  root_e2e: string
  rounds: number
  nodes: TNode[]
  edges: TEdge[]
}

export interface Score {
  key: string
  account_id: string
  ispb: string
  taint_in: number
  risk: number
  score: number
  prioritized: boolean
  priority: number
  reasons: string[]
  signals: {
    age_days: number | null
    kyc_tier: number | null
    inbound_90d: number
    senders_90d: number
    prior_marks: number
    last_mark_days: number | null
  }
}

export interface NI {
  ni_id: string
  ispb: string
  account_id: string
  node: string
  e2e: string
  priority: number
  amount: number
  blocked: number
  blocked_at_block: number
  status: 'RECEIVED' | 'BLOCKED' | 'AGREED' | 'DISAGREED' | 'CLOSED'
  decision: '' | 'AGREED' | 'DISAGREED'
  refunded: number
  refund_e2e: string
  connected: boolean
  cdc_ms: number | null
}

export interface Summary {
  contested: number
  blocked: number
  recovered: number
  recovered_pct: number
  med1: number
  med1_pct: number
  lost_cash_out: number
  not_prioritized: number
  accounts_traced: number
  nis: number
  prioritized: number
}

export interface Case {
  recovery_id: string
  root_e2e_id: string
  victim_account: string
  contested: number
  status: string
  stage: string
  trace: Trace | null
  scores: Score[]
  nis: NI[]
  events: { at: string; stage: string; text: string }[]
  summary: Summary
}

export interface QueryRecord {
  seq: number
  title: string
  sql: string
  ms: number
  rows: number
  at: string
  stage: string
  error: string
}

export interface ScamHop {
  at: string
  payer: string
  payee: string
  amount: number
  e2e: string
  kind: 'PIX' | 'CASH_OUT'
}

export interface ScamState {
  running: boolean
  lines: ScamHop[]
  root: string | null
  error: string | null
}

export interface Stats {
  pix_ledger: { total: number; iceberg_only: number }
  med_events: { total: number; iceberg_only: number }
  retention_s: number
}

export interface StoryState {
  traffic: boolean
  traffic_rate: number
  scam: ScamState | null
  recovery_id: string | null
  victim: string
  case: Case | null
  stats: Stats | null
  bus_seq: number
}

/** One CDC record as the ticker reads it back through Redpanda SQL. */
export interface CdcEvent {
  topic: 'pix_ledger' | 'med_events'
  table: 'ledger_entries' | 'funds_recoveries' | 'infraction_reports'
  ispb: string
  institution: string
  cdc_op: string
  ts: string
  p: number
  o: number
  end_to_end_id?: string
  account_id?: string
  direction?: 'DEBIT' | 'CREDIT'
  amount_cents?: number
  counterparty_acct?: string
  entry_type?: string
  recovery_id?: string
  status?: string
  ni_id?: string
  blocked_cents?: number
  infraction_amount_cents?: number
  recovered_cents?: number
  contested_cents?: number
}

export interface VictimView {
  account: string
  balance: number
  recent: {
    end_to_end_id: string
    direction: 'DEBIT' | 'CREDIT'
    amount_cents: number
    counterparty_acct: string
    entry_type: string
    recovery_id: string | null
    occurred_at: string
  }[]
}
