// The three simulated institutions (app/med2/banks.py) and money formatting.

export type BankCode = 'aurora' | 'vento' | 'cerrado'

export interface Bank {
  code: BankCode
  ispb: string
  name: string
  prefix: string
  hex: string
}

export const BANKS: Record<BankCode, Bank> = {
  aurora: { code: 'aurora', ispb: '11111111', name: 'Banco Aurora', prefix: 'AUR', hex: '#60a5fa' },
  vento: { code: 'vento', ispb: '22222222', name: 'Fintech Vento', prefix: 'VEN', hex: '#e879f9' },
  cerrado: { code: 'cerrado', ispb: '33333333', name: 'Banco Cerrado', prefix: 'CER', hex: '#fbbf24' },
}
export const BANK_LIST: Bank[] = [BANKS.aurora, BANKS.vento, BANKS.cerrado]

export const bankByIspb = (ispb: string): Bank => BANK_LIST.find(b => b.ispb === ispb) ?? BANKS.aurora
export const bankByAccount = (account: string): Bank =>
  BANK_LIST.find(b => account.startsWith(b.prefix + '-')) ?? BANKS.aurora

/** Integer centavos to "R$ 5.000" (or "R$ 1.234,56" when there are centavos). */
export function brl(cents: number): string {
  const c = Math.round(cents)
  const whole = c % 100 === 0
  return 'R$ ' + (c / 100).toLocaleString('pt-BR', { minimumFractionDigits: whole ? 0 : 2, maximumFractionDigits: 2 })
}

export const shortE2e = (e2e?: string | null) => (e2e ? 'E2E…' + e2e.slice(-4) : '—')

export const hhmmss = (iso: string) => new Date(iso).toTimeString().slice(0, 8)

/** The scripted scam's mule accounts (simulator/med2sim.py, design §5.2), labelled as on stage. */
export const MULES: Record<string, string> = {
  'VEN-000417': 'M1', 'CER-001982': 'M2', 'VEN-003391': 'M3', 'AUR-120577': 'M4',
}
