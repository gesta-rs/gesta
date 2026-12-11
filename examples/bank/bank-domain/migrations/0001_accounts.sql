-- The Accounts projection: one row per account, kept by bank_domain::Accounts.
CREATE TABLE accounts (
    id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    balance INTEGER NOT NULL DEFAULT 0,
    transactions INTEGER NOT NULL DEFAULT 0,
    opened_at INTEGER NOT NULL
);
CREATE INDEX accounts_owner ON accounts (owner);
