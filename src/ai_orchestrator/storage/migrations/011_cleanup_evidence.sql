-- Preserve every cleanup/Git observation alongside its ordered recovery decision.
-- Original execution outcomes and schema-10 recovery decisions stay unchanged.
ALTER TABLE recovery_events ADD COLUMN evidence TEXT;
