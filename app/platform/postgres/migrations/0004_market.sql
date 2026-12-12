-- State of a symbol's indicators, written when a candle closes.
ALTER TABLE symbol_state ADD COLUMN series jsonb;

-- Twelve Data credits spent in each minute, shared by every process so that
-- together they stay within the plan's limit.
CREATE TABLE api_credits (
    minute timestamptz PRIMARY KEY,
    used   integer NOT NULL
);

-- Closed daily candles. One fetch per symbol per day serves every rule and
-- every user; fetched_at says when the symbol was last refreshed.
CREATE TABLE daily_candles (
    symbol text             NOT NULL,
    day    date             NOT NULL,
    close  double precision NOT NULL,
    PRIMARY KEY (symbol, day)
);
CREATE TABLE daily_fetches (
    symbol     text PRIMARY KEY,
    fetched_at timestamptz NOT NULL
);
