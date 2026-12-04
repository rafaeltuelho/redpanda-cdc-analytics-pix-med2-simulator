// Console text in English and Brazilian Portuguese. The language comes from ?lang=en|pt-BR,
// then the viewer's last choice, then the browser's language. The MED stage names stay in
// Portuguese in both (they are the BCB's names), and so do data values: table names, CDC
// operations, ledger directions, account IDs and the DICT trace parameters.
//
// The engine writes its query titles and score reasons in English (the CLI prints them too),
// so engineText() translates the known ones on the way to the screen.

import { createContext, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'

/** The MED 2.0 stages as the BCB names them. */
export const MED_STAGES = ['Instauração', 'Rastreio', 'Priorização', 'Bloqueio', 'Análise', 'Devolução', 'Conclusão']

export type Lang = 'en' | 'pt-BR'
export const LANGS: { code: Lang; label: string }[] = [{ code: 'en', label: 'EN' }, { code: 'pt-BR', label: 'PT' }]

const plural = (n: number, one: string, many: string) => (n === 1 ? one : many)

const en = {
  locale: 'en-US',
  title: 'MED 2.0 Recovery Console',
  noRecovery: 'Redpanda CDC · Iceberg · SQL — no open recovery',
  caseLine: (id: string, root: string, bank: string) => `${id} · root ${root} · ${bank}`,
  tabRecovery: 'Recovery',
  tabArchitecture: 'Architecture',
  language: 'Language',
  traffic: (on: boolean) => `traffic ${on ? 'on' : 'off'}`,
  trafficTitle: 'Background Pix traffic from the simulator',
  app: 'App',
  appTitle: 'Victim app and bank analysts panel (B)',
  flow: 'Flow',
  flowTitle: 'Data flow drawer (F)',
  sqlTitle: 'SQL inspector drawer (Q)',
  cdcTitle: 'CDC event ticker (C)',
  compsTitle: 'Components panel (P)',
  recoveryIdTitle: 'Funds recovery ID',
  newRun: 'New run',
  newRunTitle: 'Forget this recovery and play a new scam',
  next: 'Next ▶',
  sendDecisionsNext: 'Send decisions ▶',
  simulator: 'simulator',
  offline: 'Lost the event stream to the API; reconnecting…',
  summary: (rec: string, contested: string, pct: number, med1: string, med1Pct: number) =>
    <>Recovered <b style={{ color: 'var(--refund)' }}>{rec}</b> of {contested} ({pct}%). MED 1.0 would have stopped at the first account: <b>{med1} ({med1Pct}%)</b>.</>,
  /** The MED stages, in the header and on each SQL card; the BCB's Portuguese names are the originals. */
  stages: ['Opening', 'Tracing', 'Prioritization', 'Blocking', 'Analysis', 'Refund', 'Closing'],
  steps: [
    { t: 'A normal day', x: 'Background Pix traffic between three institutions. Each bank’s Postgres ledger streams through its own CDC pipeline; 90 days of history sit in Iceberg.' },
    { t: 'The scam', x: 'Ana pays R$ 5.000 to a fake seller. Within minutes the money spreads across mule accounts in all three banks (the simulator plays it 10× faster).' },
    { t: '1 · Opening', x: 'Ana reports the scam in Aurora’s app. Aurora opens a Funds Recovery on the root transaction; CDC carries it to the MED layer in seconds.' },
    { t: '2 · Tracing', x: 'Redpanda SQL has no recursive CTEs, so the engine runs one query per hop (breadth-first) with the BCB trace parameters. Open SQL to see each one, or change a parameter and re-run.' },
    { t: '3–4 · Prioritization & Blocking', x: '90 days of history (Iceberg) rank the traced accounts. The engine writes infraction notifications (NIs) to each bank’s Postgres; blocks come back through CDC.' },
    { t: '5 · Analysis', x: 'Receiving PSPs accept or reject each NI within 7 days. Only branches connected to the root can be refunded. Try rejecting Cerrado’s NI, then send the decisions.' },
    { t: '6–7 · Refund & Closing', x: 'Refunds run in sequence: root receiver first, then by priority, each capped at what is still owed. Each refund is a new Pix that lands in Ana’s account via CDC.' },
  ],
  busy: {
    trace: 'Tracing: tracing hop by hop in Redpanda SQL',
    scam: 'The scam: the simulator is writing both legs of each transfer',
    report: 'Opening: waiting for the recovery to arrive via CDC',
    prioritize: 'Prioritization: scoring from 90 days of history',
    block: 'Blocking: NIs written to the banks; waiting for CDC to confirm the blocks',
    refund: 'Refund: refunds in sequence, each confirmed via CDC',
    analysis: 'Analysis: banks send their decisions; waiting for CDC',
    reset: 'Starting over',
  },
  hop: (n: number) => `hop ${n}`,
  tracing: 'tracing…',
  hopsDone: (n: number) => `done · ${n} ${plural(n, 'hop', 'hops')}`,

  // Participants
  victimTab: 'Victim · Aurora app',
  banksTab: 'Bank analysts',
  vsteps: ['Recovery opened', 'Tracing the money', 'Blocking funds', 'Banks analysing (≤ 7 d)', 'Refunds'],
  balance: 'Balance',
  recent: 'Recent',
  medRefund: 'MED refund',
  loadingSql: 'loading from Redpanda SQL…',
  dealSponsored: 'Sponsored',
  dealText: 'Last units! Top-of-the-line smartphone, 50% off, today only. Pay with Pix and get it tomorrow 📦',
  dealLikes: '1.2k likes · 318 comments',
  dealCta: 'Buy with Pix',
  dealTitle: 'Ana buys the phone: run the scam',
  dealWait: 'Wait for the current step to finish',
  pixSent: 'Pix sent',
  toShop: (bank: string) => `to Loja EletroTop · ${bank}`,
  sendingPix: 'Sending Pix…',
  sellerGone: 'Minutes later · the seller stopped replying. Website offline.',
  reportScam: 'Report a scam (MED)',
  reportTitle: 'Report the scam and open a funds recovery',
  reportWait: 'Wait for the scam to finish',
  contestPix: 'Contest this Pix',
  transaction: 'Transaction',
  amount: 'Amount',
  reason: 'Reason',
  fakeSeller: 'Fake seller',
  recoveryOpened: 'Funds recovery opened',
  followMoney: 'We’ll follow your money beyond the first account.',
  submitting: 'Submitting report…',
  blockedSoFar: 'Blocked so far',
  involved: (inst: number | string, hops: number) => `${inst} institutions involved · ${hops} ${plural(hops, 'hop', 'hops')} traced`,
  medRefunds: 'MED refunds',
  waitingRefund: 'waiting for first refund…',
  recovered: 'Recovered',
  of: 'of',
  recoveryClosed: 'Recovery closed',
  backHome: 'Home',
  backHomeTitle: 'Back to the app’s home, with Ana’s balance',
  backOffice: 'MED back-office',
  noNis: 'No infraction notifications',
  req: 'req',
  refundedAmt: (x: string) => `refunded ${x}`,
  blockedAmt: (x: string) => `blocked ${x}`,
  risk: 'risk',
  branchOff: 'branch disconnected from the root: no refund',
  agree: 'Agree',
  reject: 'Reject',
  sendDecisions: (rejected: number) => `Send decisions${rejected ? ` (${rejected} rejected)` : ' (all agree)'}`,
  niStatus: { RECEIVED: 'RECEIVED', BLOCKED: 'BLOCKED', AGREED: 'AGREED', DISAGREED: 'DISAGREED', REFUNDED: 'REFUNDED', RELEASED: 'RELEASED', CLOSED: 'CLOSED' } as Record<string, string>,

  // Money trail
  moneyTrail: 'Money trail',
  openSql: 'Open the SQL inspector',
  noQueries: 'no queries yet',
  victim: 'Victim',
  root: 'ROOT',
  receivedAmt: (x: string) => `received ${x}`,
  inFlightNode: 'in flight…',
  atRest: (x: string) => `at rest · ${x}`,
  cashOutLeft: (x: string) => `cash-out · ${x} left`,
  taintedLeft: (x: string) => `${x} tainted left`,
  maxHops: (x: string) => `max hops · ${x}`,
  maxTx: (x: string) => `max transactions · ${x}`,
  scoreTip: (risk: string, taint: string, score: string) => `risk ${risk} × ${taint} tainted = score ${score}`,
  notPrioritized: 'not prioritized',
  blockedNode: (x: string) => `🔒 ${x} blocked`,
  niRejected: 'NI rejected · block released',
  fraudMark: '⚑ fraud mark',
  markedDisc: 'marked · branch disconnected',
  refundedNode: (x: string) => `✓ ${x} refunded`,
  closedNothing: 'closed · nothing left to refund',
  inFlightEdge: (x: string) => `${x} · in flight`,
  partOf: (x: string, y: string) => `${x} of ${y}`,
  cash: ['CASH', 'OUT'],
  legend: { pix: 'Pix transfer', traced: 'traced (tainted)', inFlight: 'in flight', depri: 'not prioritized', blocked: 'blocked (CDC-confirmed)', refund: 'refund', hover: 'hover a card for its score' },
  badge: {
    age: (d: number) => `${d} days old`,
    senders: (i: number, s: number) => `${i} in / ${s} senders`,
    kyc1: 'KYC tier 1',
    business: (y: number) => `business · ${y} yrs · steady`,
    marked: (d: number) => `⚑ marked ${d === 0 ? 'today' : d < 14 ? `${d} d ago` : `${Math.round(d / 7)} wk ago`}`,
  },

  // Panels
  copy: 'copy',
  copied: 'copied',
  copyFailed: 'copy failed',
  copyTitle: 'Copy this statement to run it yourself',
  cdcFields: { contested: 'contested', recovered: 'recovered', amount: 'amount', blocked: 'blocked' },
  waitingCdc: 'Waiting for CDC records… (start background traffic in the header)',
  scoreboard: 'Recovery scoreboard',
  contested: 'Contested',
  blocked: 'Blocked',
  med1Here: (p: number) => `MED 1.0 here: ${p}%`,
  inspector: 'Redpanda SQL · query inspector',
  interactive: 'INTERACTIVE',
  rerun: 'Re-run trace with these parameters',
  rows: (n: number) => `${n} ${plural(n, 'row', 'rows')}`,
  liveIceberg: (table: string) => `${table} · live topic + Iceberg`,
  queriesEmpty: 'Queries the recovery engine runs appear here.',

  // Data flow and architecture
  dataFlow: 'Data flow',
  coordinatorView: 'coordinator view',
  cdcRate: 'CDC events / s',
  icebergOnly: 'ledger rows only in Iceberg',
  icebergOnlyLong: 'ledger rows only in Iceberg (older than retention)',
  ledgerTotal: 'ledger rows, live + Iceberg',
  retention: 'topic retention · 60 s Iceberg lag target',
  cdcHeader: 'CDC events · postgres_cdc → pix_ledger / med_events · read back through Redpanda SQL',
  pipelines: '3 pipelines',
  cdcEvents: 'CDC events',
  archLive: 'Architecture · live',
  sameEvents: 'same events as the Recovery view',
  components: 'Components',
  flowText: {
    postgres: 'postgres', topic: 'topic', liveHistory: 'live + history', console: 'Console',
    ledger: 'postgres · ledger', connectSub: 'cdc → enrich → route', icebergOn: (r: string) => `Iceberg on · ${r}`,
    sqlSub: 'live + history · pg wire', iceTables: 'Iceberg tables',
    cols: ['SOURCES · EACH BANK', 'REDPANDA CONNECT', 'TOPICS', 'REDPANDA SQL', 'APP'],
    writeBack: 'write-back: NIs · blocks · refunds → bank Postgres → CDC',
    zoneBanks: 'EACH BANK’S INFRASTRUCTURE',
    zoneBcb: 'BCB · DICT / SPI',
  },
  comps: [
    { title: 'Bank ledgers · Postgres ×3', items: [<><code>ledger_entries</code>, <code>funds_recoveries</code>, <code>infraction_reports</code></>, 'Logical replication on; apps untouched'] },
    { title: 'Redpanda Connect · 3 pipelines', items: [<><code>postgres_cdc</code> → flatten (Bloblang)</>, <>enrich: <code>sql_select</code> + cache (account age, KYC)</>, <>route by table → <code>schema_registry_encode</code></>] },
    { title: 'Topics · Iceberg-enabled', items: [<><code>pix_ledger</code> keyed by E2E ID</>, <><code>med_events</code> keyed by recovery ID</>, 'Short retention: history only lives in Iceberg'] },
    { title: 'Iceberg tables', items: ['Parquet in S3, AWS Glue REST catalog', '90 days of Pix + past MED cases'] },
    { title: 'Redpanda SQL', items: [<>One <code>SELECT</code> spans live topic + Iceberg</>, 'Postgres wire; read-only; no recursive CTEs → one query per hop'] },
    { title: 'Recovery console', items: ['FastAPI + React; plays DICT/GRAF', 'Writes NIs, blocks, refunds to bank Postgres → back via CDC'] },
  ] as { title: string; items: ReactNode[] }[],
}

export type Dict = typeof en

const pt: Dict = {
  locale: 'pt-BR',
  title: 'Console de Recuperação MED 2.0',
  noRecovery: 'Redpanda CDC · Iceberg · SQL — nenhuma recuperação aberta',
  caseLine: (id, root, bank) => `${id} · raiz ${root} · ${bank}`,
  tabRecovery: 'Recuperação',
  tabArchitecture: 'Arquitetura',
  language: 'Idioma',
  traffic: on => `tráfego ${on ? 'ligado' : 'desligado'}`,
  trafficTitle: 'Tráfego Pix de fundo, gerado pelo simulador',
  app: 'App',
  appTitle: 'Painel do app da vítima e dos analistas dos bancos (B)',
  flow: 'Fluxo',
  flowTitle: 'Painel de fluxo de dados (F)',
  sqlTitle: 'Inspetor de SQL (Q)',
  cdcTitle: 'Eventos CDC (C)',
  compsTitle: 'Painel de componentes (P)',
  recoveryIdTitle: 'ID da recuperação de fundos',
  newRun: 'Nova rodada',
  newRunTitle: 'Esquecer esta recuperação e simular um novo golpe',
  next: 'Próximo ▶',
  sendDecisionsNext: 'Enviar decisões ▶',
  simulator: 'simulador',
  offline: 'A conexão de eventos com a API caiu; reconectando…',
  summary: (rec, contested, pct, med1, med1Pct) =>
    <>Recuperado <b style={{ color: 'var(--refund)' }}>{rec}</b> de {contested} ({pct}%). O MED 1.0 teria parado na primeira conta: <b>{med1} ({med1Pct}%)</b>.</>,
  stages: [...MED_STAGES],
  steps: [
    { t: 'Um dia normal', x: 'Tráfego Pix de fundo entre três instituições. O ledger Postgres de cada banco é transmitido pelo seu próprio pipeline de CDC; 90 dias de histórico ficam no Iceberg.' },
    { t: 'O golpe', x: 'Ana paga R$ 5.000 a um vendedor falso. Em minutos, o dinheiro se espalha por contas laranja nos três bancos (o simulador acelera 10×).' },
    { t: '1 · Instauração', x: 'Ana denuncia o golpe no app do Aurora. O Aurora abre uma recuperação de valores na transação raiz; o CDC a leva à camada do MED em segundos.' },
    { t: '2 · Rastreio', x: 'O Redpanda SQL não tem CTEs recursivas, então o motor roda uma consulta por salto (em largura) com os parâmetros de rastreio do BCB. Abra o SQL para ver cada uma, ou mude um parâmetro e refaça.' },
    { t: '3–4 · Priorização & Bloqueio', x: '90 dias de histórico (Iceberg) ordenam as contas rastreadas. O motor grava notificações de infração (NIs) no Postgres de cada banco; os bloqueios voltam pelo CDC.' },
    { t: '5 · Análise', x: 'Os PSPs recebedores aceitam ou recusam cada NI em até 7 dias. Só ramos ligados à raiz podem ser devolvidos. Experimente recusar a NI do Cerrado e envie as decisões.' },
    { t: '6–7 · Devolução & Conclusão', x: 'As devoluções saem em sequência: primeiro o recebedor da raiz, depois por prioridade, cada uma limitada ao que ainda falta. Cada devolução é um novo Pix que chega à conta da Ana via CDC.' },
  ],
  busy: {
    trace: 'Rastreio: seguindo salto a salto no Redpanda SQL',
    scam: 'O golpe: o simulador grava as duas pernas de cada transferência',
    report: 'Instauração: aguardando a recuperação chegar via CDC',
    prioritize: 'Priorização: pontuando com 90 dias de histórico',
    block: 'Bloqueio: NIs gravadas nos bancos; aguardando o CDC confirmar os bloqueios',
    refund: 'Devolução: devoluções em sequência, cada uma confirmada via CDC',
    analysis: 'Análise: os bancos enviam suas decisões; aguardando o CDC',
    reset: 'Recomeçando',
  },
  hop: n => `salto ${n}`,
  tracing: 'rastreando…',
  hopsDone: n => `concluído · ${n} ${plural(n, 'salto', 'saltos')}`,

  victimTab: 'Vítima · app Aurora',
  banksTab: 'Analistas dos bancos',
  vsteps: ['Recuperação aberta', 'Rastreando o dinheiro', 'Bloqueando valores', 'Bancos analisando (≤ 7 d)', 'Devoluções'],
  balance: 'Saldo',
  recent: 'Recentes',
  medRefund: 'Devolução MED',
  loadingSql: 'carregando do Redpanda SQL…',
  dealSponsored: 'Patrocinado',
  dealText: 'Últimas unidades! Smartphone top de linha com 50% de desconto, só hoje. Pague com Pix e receba amanhã 📦',
  dealLikes: '1,2 mil curtidas · 318 comentários',
  dealCta: 'Comprar com Pix',
  dealTitle: 'Ana compra o celular: rodar o golpe',
  dealWait: 'Aguarde a etapa atual terminar',
  pixSent: 'Pix enviado',
  toShop: bank => `para Loja EletroTop · ${bank}`,
  sendingPix: 'Enviando Pix…',
  sellerGone: 'Minutos depois · o vendedor parou de responder. Site fora do ar.',
  reportScam: 'Denunciar golpe (MED)',
  reportTitle: 'Denunciar o golpe e abrir uma recuperação de valores',
  reportWait: 'Aguarde o golpe terminar',
  contestPix: 'Contestar este Pix',
  transaction: 'Transação',
  amount: 'Valor',
  reason: 'Motivo',
  fakeSeller: 'Vendedor falso',
  recoveryOpened: 'Recuperação de valores aberta',
  followMoney: 'Vamos seguir o seu dinheiro além da primeira conta.',
  submitting: 'Enviando a denúncia…',
  blockedSoFar: 'Bloqueado até agora',
  involved: (inst, hops) => `${inst} instituições envolvidas · ${hops} ${plural(hops, 'salto rastreado', 'saltos rastreados')}`,
  medRefunds: 'Devoluções MED',
  waitingRefund: 'aguardando a primeira devolução…',
  recovered: 'Recuperado',
  of: 'de',
  recoveryClosed: 'Recuperação encerrada',
  backHome: 'Início',
  backHomeTitle: 'Voltar ao início do app, com o saldo da Ana',
  backOffice: 'retaguarda MED',
  noNis: 'Nenhuma notificação de infração',
  req: 'pedido',
  refundedAmt: x => `devolvido ${x}`,
  blockedAmt: x => `bloqueado ${x}`,
  risk: 'risco',
  branchOff: 'ramo desconectado da raiz: sem devolução',
  agree: 'Aceitar',
  reject: 'Recusar',
  sendDecisions: rejected => `Enviar decisões${rejected ? ` (${rejected} ${plural(rejected, 'recusada', 'recusadas')})` : ' (todas aceitas)'}`,
  niStatus: { RECEIVED: 'RECEBIDA', BLOCKED: 'BLOQUEADA', AGREED: 'ACEITA', DISAGREED: 'RECUSADA', REFUNDED: 'DEVOLVIDA', RELEASED: 'LIBERADA', CLOSED: 'ENCERRADA' },

  moneyTrail: 'Rastro do dinheiro',
  openSql: 'Abrir o inspetor de SQL',
  noQueries: 'nenhuma consulta ainda',
  victim: 'Vítima',
  root: 'RAIZ',
  receivedAmt: x => `recebeu ${x}`,
  inFlightNode: 'em trânsito…',
  atRest: x => `parado · ${x}`,
  cashOutLeft: x => `saque · restam ${x}`,
  taintedLeft: x => `restam ${x} contaminados`,
  maxHops: x => `máx. de saltos · ${x}`,
  maxTx: x => `máx. de transações · ${x}`,
  scoreTip: (risk, taint, score) => `risco ${risk} × ${taint} contaminado = pontuação ${score}`,
  notPrioritized: 'não priorizada',
  blockedNode: x => `🔒 ${x} bloqueado`,
  niRejected: 'NI recusada · bloqueio liberado',
  fraudMark: '⚑ marcação de fraude',
  markedDisc: 'marcada · ramo desconectado',
  refundedNode: x => `✓ ${x} devolvido`,
  closedNothing: 'encerrada · nada a devolver',
  inFlightEdge: x => `${x} · em trânsito`,
  partOf: (x, y) => `${x} de ${y}`,
  cash: ['SAQUE'],
  legend: { pix: 'transferência Pix', traced: 'rastreado (contaminado)', inFlight: 'em trânsito', depri: 'não priorizado', blocked: 'bloqueado (confirmado via CDC)', refund: 'devolução', hover: 'passe o mouse num cartão para ver a pontuação' },
  badge: {
    age: d => `conta de ${d} dias`,
    senders: (i, s) => `${i} recebidas / ${s} pagadores`,
    kyc1: 'KYC nível 1',
    business: y => `empresa · ${y} anos · estável`,
    marked: d => `⚑ marcada ${d === 0 ? 'hoje' : d < 14 ? `há ${d} d` : `há ${Math.round(d / 7)} sem`}`,
  },

  copy: 'copiar',
  copied: 'copiado',
  copyFailed: 'falha ao copiar',
  copyTitle: 'Copiar esta instrução para executá-la você mesmo',
  cdcFields: { contested: 'contestado', recovered: 'recuperado', amount: 'valor', blocked: 'bloqueado' },
  waitingCdc: 'Aguardando registros CDC… (ligue o tráfego de fundo no cabeçalho)',
  scoreboard: 'Placar da recuperação',
  contested: 'Contestado',
  blocked: 'Bloqueado',
  med1Here: p => `MED 1.0 parava aqui: ${p}%`,
  inspector: 'Redpanda SQL · inspetor de consultas',
  interactive: 'INTERATIVO',
  rerun: 'Refazer o rastreio com estes parâmetros',
  rows: n => `${n} ${plural(n, 'linha', 'linhas')}`,
  liveIceberg: table => `${table} · tópico ao vivo + Iceberg`,
  queriesEmpty: 'As consultas que o motor de recuperação roda aparecem aqui.',

  dataFlow: 'Fluxo de dados',
  coordinatorView: 'visão do coordenador',
  cdcRate: 'eventos CDC / s',
  icebergOnly: 'linhas do ledger só no Iceberg',
  icebergOnlyLong: 'linhas do ledger só no Iceberg (mais antigas que a retenção)',
  ledgerTotal: 'linhas do ledger, ao vivo + Iceberg',
  retention: 'retenção do tópico · meta de 60 s de atraso no Iceberg',
  cdcHeader: 'Eventos CDC · postgres_cdc → pix_ledger / med_events · lidos de volta pelo Redpanda SQL',
  pipelines: '3 pipelines',
  cdcEvents: 'Eventos CDC',
  archLive: 'Arquitetura · ao vivo',
  sameEvents: 'os mesmos eventos da visão Recuperação',
  components: 'Componentes',
  flowText: {
    postgres: 'postgres', topic: 'tópico', liveHistory: 'ao vivo + histórico', console: 'Console',
    ledger: 'postgres · ledger', connectSub: 'cdc → enriquece → roteia', icebergOn: r => `Iceberg ligado · ${r}`,
    sqlSub: 'ao vivo + histórico · pg wire', iceTables: 'Tabelas Iceberg',
    cols: ['FONTES · CADA BANCO', 'REDPANDA CONNECT', 'TÓPICOS', 'REDPANDA SQL', 'APP'],
    writeBack: 'retorno: NIs · bloqueios · devoluções → Postgres do banco → CDC',
    zoneBanks: 'INFRAESTRUTURA DE CADA BANCO',
    zoneBcb: 'BCB · DICT / SPI',
  },
  comps: [
    { title: 'Ledgers dos bancos · Postgres ×3', items: [<><code>ledger_entries</code>, <code>funds_recoveries</code>, <code>infraction_reports</code></>, 'Replicação lógica ligada; apps intocados'] },
    { title: 'Redpanda Connect · 3 pipelines', items: [<><code>postgres_cdc</code> → achata (Bloblang)</>, <>enriquece: <code>sql_select</code> + cache (idade da conta, KYC)</>, <>roteia por tabela → <code>schema_registry_encode</code></>] },
    { title: 'Tópicos · com Iceberg', items: [<><code>pix_ledger</code> com chave E2E ID</>, <><code>med_events</code> com chave ID da recuperação</>, 'Retenção curta: o histórico só vive no Iceberg'] },
    { title: 'Tabelas Iceberg', items: ['Parquet no S3, catálogo REST do AWS Glue', '90 dias de Pix + casos MED passados'] },
    { title: 'Redpanda SQL', items: [<>Um <code>SELECT</code> cobre o tópico ao vivo + Iceberg</>, 'Protocolo Postgres; só leitura; sem CTEs recursivas → uma consulta por salto'] },
    { title: 'Console de recuperação', items: ['FastAPI + React; faz o papel do DICT/GRAF', 'Grava NIs, bloqueios e devoluções no Postgres dos bancos → volta via CDC'] },
  ],
}

const DICTS: Record<Lang, Dict> = { en, 'pt-BR': pt }

// ---------------------------------------------------------------- engine text

const PT_ENGINE: [RegExp, (m: RegExpMatchArray) => string][] = [
  // Query titles (app/med2/trace.py, priority.py, recovery.py)
  [/^Root transaction \(the payment the victim contests\)$/, () => 'Transação raiz (o pagamento que a vítima contesta)'],
  [/^Hop (\d+): where did the money go from (.+?)(?: and (\d+) more)?$/,
    m => `Salto ${m[1]}: para onde foi o dinheiro de ${m[2]}${m[3] ? ` e mais ${m[3]}` : ''}`],
  [/^Hop (\d+): did the in-flight transfers land\?$/, m => `Salto ${m[1]}: as transferências em trânsito chegaram?`],
  [/^History: 90 days of money in, per traced account$/, () => 'Histórico: 90 dias de entradas, por conta rastreada'],
  [/^Prior fraud marks: accepted NIs in earlier recoveries$/, () => 'Marcações de fraude anteriores: NIs aceitas em recuperações passadas'],
  [/^Funds recoveries opened by payer PSPs$/, () => 'Recuperações de valores abertas pelos PSPs pagadores'],
  [/^Blocks confirmed via CDC$/, () => 'Bloqueios confirmados via CDC'],
  [/^Decisions confirmed via CDC$/, () => 'Decisões confirmadas via CDC'],
  [/^Refunds landed in the victim's account$/, () => 'Devoluções creditadas na conta da vítima'],
  // Score reasons (app/med2/priority.py)
  [/^received the root transaction$/, () => 'recebeu a transação raiz'],
  [/^account opened (\d+) days ago$/, m => `conta aberta há ${m[1]} dias`],
  [/^account (\d+) days old$/, m => `conta com ${m[1]} dias`],
  [/^KYC tier 1 \(basic\)$/, () => 'KYC nível 1 (básico)'],
  [/^marked as fraudster in (\d+) earlier MED cases?, last (today|(\d+) days? ago)$/, m => {
    const n = +m[1], when = m[2] === 'today' ? 'hoje' : `há ${m[3]} ${plural(+m[3], 'dia', 'dias')}`
    return `marcada como fraudadora em ${n} ${plural(n, 'caso MED anterior', 'casos MED anteriores')}, o último ${when}`
  }],
  [/^(\d+) transfers in from (\d+) different senders in (\d+) days$/,
    m => `${m[1]} transferências recebidas de ${m[2]} pagadores diferentes em ${m[3]} dias`],
  [/^business account, (\d+) years old, steady history \((\d+) payments in 90 days\)$/,
    m => `conta empresarial, ${m[1]} anos, histórico estável (${m[2]} pagamentos em 90 dias)`],
]

/** The engine's English query titles and score reasons, in the console's language. */
export function engineText(text: string, lang: Lang): string {
  if (lang === 'en') return text
  for (const [re, f] of PT_ENGINE) {
    const m = text.match(re)
    if (m) return f(m)
  }
  return text
}

// ---------------------------------------------------------------- context

const KEY = 'med2.lang'

function initialLang(): Lang {
  const q = new URLSearchParams(location.search).get('lang')
  if (q) return q.toLowerCase().startsWith('pt') ? 'pt-BR' : 'en'
  try {
    const saved = localStorage.getItem(KEY)
    if (saved === 'en' || saved === 'pt-BR') return saved
  } catch { /* storage blocked: fall through */ }
  return navigator.language.toLowerCase().startsWith('pt') ? 'pt-BR' : 'en'
}

interface I18n {
  lang: Lang
  setLang: (l: Lang) => void
  t: Dict
  /** Engine text (query titles, score reasons) in the current language. */
  et: (text: string) => string
  /** A number in the current locale. */
  num: (n: number, digits?: number) => string
}

const Ctx = createContext<I18n | null>(null)

export function I18nProvider({ children }: { children: ReactNode }) {
  const [lang, setLangState] = useState<Lang>(initialLang)
  const setLang = (l: Lang) => {
    setLangState(l)
    try { localStorage.setItem(KEY, l) } catch { /* per-viewer convenience only */ }
  }
  useEffect(() => {
    document.documentElement.lang = lang
    document.title = DICTS[lang].title
  }, [lang])
  const value = useMemo<I18n>(() => {
    const t = DICTS[lang]
    return {
      lang, setLang, t,
      et: s => engineText(s, lang),
      num: (n, digits) => n.toLocaleString(t.locale, digits === undefined ? undefined : { minimumFractionDigits: digits, maximumFractionDigits: digits }),
    }
  }, [lang]) // eslint-disable-line react-hooks/exhaustive-deps
  return <Ctx.Provider value={value}>{children}</Ctx.Provider>
}

export function useI18n(): I18n {
  const v = useContext(Ctx)
  if (!v) throw new Error('useI18n outside I18nProvider')
  return v
}
