// Left column: the victim's banking app, or the receiving banks' MED back offices.

import { BANKS, bankByIspb, brl, hhmmss, shortE2e } from '../banks'
import { useI18n } from '../i18n'
import type { Case, NI, ScamHop, VictimView } from '../types'

export type PView = 'victim' | 'bank'
export type PhoneState = 'home' | 'sent' | 'report' | 'tracing' | 'refunds'

interface PhoneProps {
  state: PhoneState
  victim: VictimView | null
  root: ScamHop | undefined
  kase: Case | null
  vstage: number
  hops: number
  blocked: number
  recovered: number
  refunds: NI[]
  closed: boolean
  onReport?: () => void   // set once the scam has finished: the victim reports it from her app
  onHome?: () => void     // set once the recovery has closed: back to the app's home and balance
  deal?: boolean          // show the scammer's sponsored post in the feed (before the scam)
  onDeal?: () => void     // tapping its Buy with Pix button runs the scam
}

export function Phone(p: PhoneProps) {
  const { t } = useI18n()
  const hdr = (
    <div className="apph"><div className="av">A</div>
      <div><b>Banco Aurora</b><small>Ana · ag 0001 · {p.victim?.account ?? 'AUR-118204'}</small></div></div>
  )
  const steps = (a: number) => (
    <div className="steps2">{t.vsteps.map((s, i) => <div key={s} className={i < a ? 'd' : i === a ? 'a' : ''}><i />{s}</div>)}</div>
  )
  const institutions = new Set((p.kase?.trace?.nodes ?? []).filter(n => n.kind === 'account').map(n => n.ispb)).size
  let body: JSX.Element
  switch (p.state) {
    case 'home':
      body = <>
        {hdr}
        <div className="bal"><small>{t.balance}</small><b>{p.victim ? brl(p.victim.balance) : '…'}</b></div>
        <div className="card2"><h4>{t.recent}</h4>
          {(p.victim?.recent ?? []).slice(0, p.deal ? 2 : 4).map(r => (
            <div className="row" key={r.end_to_end_id + r.direction}>
              <span>{r.entry_type === 'MED_REFUND' ? t.medRefund : 'Pix'} · {r.counterparty_acct}</span>
              <span className={r.direction === 'DEBIT' ? 'neg' : 'pos'}>{r.direction === 'DEBIT' ? '−' : '+'}{brl(r.amount_cents)}</span>
            </div>
          ))}
          {!p.victim && <div className="row"><span style={{ color: 'var(--dim)' }}>{t.loadingSql}</span><span /></div>}
        </div>
        {p.deal && <div className="post">
          <div className="posth"><div className="av shop">LE</div>
            <div><b>Loja EletroTop</b><small>{t.dealSponsored} · 📍 São Paulo</small></div><span className="dots">···</span></div>
          <p>{t.dealText}</p>
          <div className="postimg"><span>📱</span><div className="price"><s>R$ 9.999</s><b>R$ 5.000</b></div></div>
          <div className="postf"><small>♥ {t.dealLikes}</small>
            <button className="cta" disabled={!p.onDeal} onClick={p.onDeal} title={p.onDeal ? t.dealTitle : t.dealWait}>{t.dealCta} ›</button></div>
        </div>}
      </>
      break
    case 'sent':
      body = <>
        {hdr}
        {p.root
          ? <div className="card2" style={{ textAlign: 'center' }}><div style={{ fontSize: 26 }}>✓</div><h4>{t.pixSent}</h4>
              <div style={{ font: '600 22px var(--mono)' }}>{brl(p.root.amount)}</div>
              <div style={{ color: 'var(--muted)', fontSize: 11, marginTop: 4 }}>{t.toShop(BANKS.vento.name)}<br />{shortE2e(p.root.e2e)} · {p.root.at}</div></div>
          : <div className="card2" style={{ textAlign: 'center', color: 'var(--muted)' }}>{t.sendingPix}</div>}
        <div className="card2" style={{ fontSize: 11, color: 'var(--muted)' }}>{t.sellerGone}</div>
        <button className="bigbtn" disabled={!p.onReport} onClick={p.onReport}
          title={p.onReport ? t.reportTitle : t.reportWait}>{t.reportScam}</button>
      </>
      break
    case 'report':
      body = <>
        {hdr}
        <div className="card2"><h4>{t.contestPix}</h4>
          <div className="row"><span>{t.transaction}</span><span>{shortE2e(p.root?.e2e ?? p.kase?.root_e2e_id)}</span></div>
          <div className="row"><span>{t.amount}</span><span>{brl(p.root?.amount ?? p.kase?.contested ?? 0)}</span></div>
          <div className="row"><span>{t.reason}</span><span>{t.fakeSeller}</span></div></div>
        {p.kase
          ? <div className="card2" style={{ borderColor: '#22d3ee66' }}><span className="pill cy">{t.recoveryOpened}</span>
              <div style={{ font: '500 11px var(--mono)', marginTop: 6 }}>{p.kase.recovery_id}</div>
              <div style={{ fontSize: 11, color: 'var(--muted)', marginTop: 4 }}>{t.followMoney}</div></div>
          : <div className="bigbtn">{t.submitting}</div>}
      </>
      break
    case 'tracing':
      body = <>
        {hdr}
        <div className="card2"><h4>{p.kase?.recovery_id}</h4>{steps(p.vstage)}</div>
        <div className="bal"><small>{t.blockedSoFar}</small><b>{brl(p.blocked)}</b></div>
        <div className="card2" style={{ fontSize: 11, color: 'var(--muted)' }}>{t.involved(institutions || '–', p.hops)}</div>
      </>
      break
    case 'refunds':
      body = <>
        {hdr}
        <div className="card2"><h4>{t.medRefunds}</h4>
          {p.refunds.length
            ? p.refunds.map(r => <div className="row" key={r.ni_id}><span>{t.medRefund} · {bankByIspb(r.ispb).name}</span><span className="pos">+{brl(r.refunded)}</span></div>)
            : <div className="row"><span style={{ color: 'var(--dim)' }}>{t.waitingRefund}</span><span /></div>}
        </div>
        <div className="bal" style={{ background: 'linear-gradient(135deg,#134e2c,#0f2a1c)' }}><small>{t.recovered}</small>
          <b>{brl(p.recovered)} <span style={{ fontSize: 12, color: '#bbf7d0' }}>{t.of} {brl(p.kase?.contested ?? 0)}</span></b></div>
        {p.closed
          ? <button className="bigbtn ok" disabled={!p.onHome} onClick={p.onHome} title={t.backHomeTitle}>{t.recoveryClosed} · {t.backHome} ›</button>
          : steps(4)}
      </>
      break
  }
  const now = new Date()
  return (
    <div className="phone"><div className="notch" />
      <div className="sb"><span>{hhmmss(now.toISOString()).slice(0, 5)}</span><span>5G ▮▮▮</span></div>
      <div className="app" key={p.state}>{body}</div>
    </div>
  )
}

interface AnalystsProps {
  kase: Case | null
  shown: NI[]
  deciding: boolean        // Análise: the presenter picks each bank's decision
  rejects: Set<string>
  onToggle: (account: string, reject: boolean) => void
  onSend: () => void
  busy: boolean
}

export function Analysts({ kase, shown, deciding, rejects, onToggle, onSend, busy }: AnalystsProps) {
  const { t, et, num } = useI18n()
  const scores = new Map((kase?.scores ?? []).map(s => [s.account_id, s]))
  const label = (n: NI) => n.refunded > 0 ? 'REFUNDED' : n.status === 'CLOSED' ? (n.decision === 'DISAGREED' ? 'DISAGREED' : 'RELEASED') : n.status
  return (
    <div className="analysts">
      {[BANKS.vento, BANKS.cerrado, BANKS.aurora].map(b => {
        const list = shown.filter(n => n.ispb === b.ispb)
        return (
          <div className="bo" key={b.code}>
            <div className="boh"><i style={{ background: b.hex }} />{b.name} · {t.backOffice}
              <span style={{ marginLeft: 'auto', color: 'var(--dim)', fontWeight: 400 }}>{list.length} NI</span></div>
            {list.length ? list.map(n => {
              const s = scores.get(n.account_id)
              const rej = rejects.has(n.account_id)
              return (
                <div className="ni" key={n.ni_id}>
                  <div className="l1"><span>{n.ni_id}</span><span className={'st-' + label(n)}>{t.niStatus[label(n)] ?? label(n)}</span></div>
                  <div className="l2"><span>{n.account_id} · {t.req} {brl(n.amount)}</span>
                    <span>{n.status === 'RECEIVED' ? '' : n.refunded ? t.refundedAmt(brl(n.refunded)) : t.blockedAmt(brl(n.blocked))}</span></div>
                  {s && <div className="why">P{n.priority} · {t.risk} {num(s.risk, 2)} · {s.reasons.slice(0, 2).map(et).join('; ')}</div>}
                  {!n.connected && n.decision === 'AGREED' && <div className="why" style={{ color: '#fdba74' }}>{t.branchOff}</div>}
                  {deciding && (
                    <div className="act">
                      <button className={rej ? '' : 'sel'} disabled={busy} onClick={() => onToggle(n.account_id, false)}>{t.agree}</button>
                      <button className={'rej' + (rej ? ' sel' : '')} disabled={busy} onClick={() => onToggle(n.account_id, true)}>{t.reject}</button>
                    </div>
                  )}
                </div>
              )
            }) : <div className="boempty">{t.noNis}</div>}
          </div>
        )
      })}
      {deciding && (
        <div className="bo send"><button className="primary" disabled={busy} onClick={onSend}>
          {t.sendDecisions(rejects.size)}</button></div>
      )}
    </div>
  )
}
