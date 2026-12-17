-- A deposit's note, in the Movements projection, as the account stored it: plain in the base
-- build, the box as JSON text in the sealed-notes build (bank_domain::NoteText). SealNotes seals
-- the plain ones, and the projection's handler writes each sealed note here.
ALTER TABLE movements ADD COLUMN note TEXT;
