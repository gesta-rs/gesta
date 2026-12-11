-- Alerts the Worker's queue consumer recorded, once each (by message id).
CREATE TABLE alerts (
    id TEXT PRIMARY KEY,
    account TEXT NOT NULL,
    amount INTEGER NOT NULL,
    correlation_id TEXT NOT NULL
);
