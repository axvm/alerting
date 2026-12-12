-- Whether the rule is evaluated on every tick. The stream subscribes only to
-- the symbols of such rules; daily rules never need a live price.
ALTER TABLE rules ADD COLUMN stream boolean NOT NULL DEFAULT true;
