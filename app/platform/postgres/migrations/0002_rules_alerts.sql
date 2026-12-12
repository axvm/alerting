CREATE TABLE rules (
    rule_id    text PRIMARY KEY,
    user_id    text        NOT NULL,
    name       text        NOT NULL,
    symbols    text[]      NOT NULL,
    condition  jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX rules_user_idx ON rules (user_id, created_at);

-- One row per rule and symbol. active is whether the condition held at the
-- last evaluation; a rule fires on false -> true. seq orders the changes: a
-- change applies only if it is newer than the one recorded, which makes a
-- replayed or concurrent write a no-op.
CREATE TABLE rule_state (
    rule_id text    NOT NULL REFERENCES rules ON DELETE CASCADE,
    symbol  text    NOT NULL,
    active  boolean NOT NULL DEFAULT false,
    gen     bigint  NOT NULL DEFAULT 0,
    seq     bigint  NOT NULL DEFAULT -1,
    PRIMARY KEY (rule_id, symbol)
);

-- gen counts a rule's firings on a symbol, so (rule_id, symbol, gen) admits
-- one alert per firing no matter how many times the write is attempted.
CREATE TABLE alerts (
    id           bigserial PRIMARY KEY,
    alert_id     text        NOT NULL UNIQUE,
    user_id      text        NOT NULL,
    rule_id      text        NOT NULL,
    symbol       text        NOT NULL,
    gen          bigint      NOT NULL,
    triggered_at timestamptz NOT NULL,
    detected_at  timestamptz NOT NULL,
    "values"     jsonb       NOT NULL,
    UNIQUE (rule_id, symbol, gen)
);
CREATE INDEX alerts_user_idx ON alerts (user_id, detected_at, id);

-- What the engine must remember about a symbol between ticks.
CREATE TABLE symbol_state (
    symbol  text PRIMARY KEY,
    last_ts timestamptz      NOT NULL,
    price   double precision NOT NULL
);

-- Outcome of an eval ticks request, written in the transaction that applies
-- it. error is NULL when the batch was accepted.
CREATE TABLE eval_batches (
    batch_id   text PRIMARY KEY,
    accepted   integer     NOT NULL,
    error      text,
    created_at timestamptz NOT NULL DEFAULT now()
);
