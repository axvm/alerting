-- Fundamentals responses as the API sent them, one per symbol and endpoint.
-- One fetch a day serves every rule and every user. A JSON null body means
-- the API has no such data for the symbol, for example earnings of an ETF.
CREATE TABLE fundamentals (
    symbol     text        NOT NULL,
    endpoint   text        NOT NULL,
    body       jsonb       NOT NULL,
    fetched_at timestamptz NOT NULL,
    PRIMARY KEY (symbol, endpoint)
);
