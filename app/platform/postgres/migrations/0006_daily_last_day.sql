-- The newest closed candle a symbol has, so the daily worker can tell which
-- rules have a candle they have not been evaluated on yet.
ALTER TABLE daily_fetches ADD COLUMN last_day date;
UPDATE daily_fetches f SET last_day = (SELECT max(day) FROM daily_candles c WHERE c.symbol = f.symbol);
