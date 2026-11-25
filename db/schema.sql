-- Ledger schema shared by every simulated institution (one database per bank).
-- Amounts are integer centavos. Timestamps are event time; the backfill writes past values.

CREATE TABLE IF NOT EXISTS accounts (
  account_id   TEXT PRIMARY KEY,          -- 'VEN-000417'
  holder_name  TEXT NOT NULL,             -- synthetic
  doc_masked   TEXT NOT NULL,             -- '***.417.***-**'
  kyc_tier     SMALLINT NOT NULL,         -- 1 basic, 2 full, 3 business
  opened_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS ledger_entries (
  entry_id          BIGSERIAL PRIMARY KEY,
  end_to_end_id     TEXT NOT NULL,        -- Pix E2E ID, same on both legs
  account_id        TEXT NOT NULL REFERENCES accounts,
  direction         TEXT NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
  amount_cents      BIGINT NOT NULL CHECK (amount_cents > 0),
  counterparty_ispb TEXT NOT NULL,
  counterparty_acct TEXT NOT NULL,
  entry_type        TEXT NOT NULL CHECK (entry_type IN ('PIX', 'CASH_OUT', 'MED_REFUND')),
  recovery_id       TEXT,                 -- set on MED_REFUND entries
  occurred_at       TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_entries_account_idx ON ledger_entries (account_id, occurred_at);

CREATE TABLE IF NOT EXISTS funds_recoveries (  -- opened by the payer's PSP
  recovery_id     TEXT PRIMARY KEY,
  root_e2e_id     TEXT NOT NULL,
  victim_account  TEXT NOT NULL REFERENCES accounts,
  contested_cents BIGINT NOT NULL,
  reason          TEXT NOT NULL,          -- FAKE_SELLER, FAKE_SUPPORT, TAMPERED_QR
  status          TEXT NOT NULL,          -- OPEN, TRACED, BLOCKING, ANALYSIS, REFUNDING, CLOSED
  recovered_cents BIGINT NOT NULL DEFAULT 0,
  updated_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS infraction_reports (  -- received by the receiving PSP
  ni_id                   TEXT PRIMARY KEY,
  recovery_id             TEXT NOT NULL,
  end_to_end_id           TEXT NOT NULL,  -- the traced transaction
  account_id              TEXT NOT NULL REFERENCES accounts,
  priority                INT NOT NULL,
  infraction_amount_cents BIGINT NOT NULL,  -- requested block (InfractionAmount)
  blocked_cents           BIGINT NOT NULL DEFAULT 0,
  status                  TEXT NOT NULL,  -- RECEIVED, BLOCKED, AGREED, DISAGREED, CLOSED
  updated_at              TIMESTAMPTZ NOT NULL
);

-- Status changes are UPDATEs; full replica identity puts the old row in CDC metadata too.
ALTER TABLE funds_recoveries   REPLICA IDENTITY FULL;
ALTER TABLE infraction_reports REPLICA IDENTITY FULL;
