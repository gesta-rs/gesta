-- The Movements projection: one row per movement of money, kept by bank_domain::Movements (in
-- the bank with its late consumers; an empty table otherwise).
CREATE TABLE movements (
    account TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    amount INTEGER NOT NULL,
    counterparty TEXT,
    at INTEGER NOT NULL,
    PRIMARY KEY (account, seq)
);
