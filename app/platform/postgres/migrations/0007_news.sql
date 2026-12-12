-- News items seen for a symbol. first_seen_at is when the engine learned of
-- the item; a news rule fires for items first seen after it was created. On
-- the first fetch of a symbol the items already there take their publication
-- time instead, so that old news does not fire a new rule.
CREATE TABLE news_items (
    symbol        text        NOT NULL,
    news_id       text        NOT NULL,
    published_at  timestamptz NOT NULL,
    title         text        NOT NULL,
    first_seen_at timestamptz NOT NULL,
    PRIMARY KEY (symbol, news_id)
);
CREATE INDEX news_items_seen_idx ON news_items (first_seen_at);

CREATE TABLE news_fetches (
    symbol     text PRIMARY KEY,
    fetched_at timestamptz NOT NULL
);
