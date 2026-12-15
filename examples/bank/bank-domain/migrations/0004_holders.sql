-- An account's holder, sealed under its owner: the box as JSON text, never the name.
ALTER TABLE accounts ADD COLUMN holder TEXT;
