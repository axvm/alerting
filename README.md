# Alert engine

A market alert engine in Go for the Twelve Data hackathon backend track. The
task as given is in [`TASK.md`](TASK.md); the public checks are in
[`evals/`](evals/).

## Levels

| Level | State | Evidence |
| --- | --- | --- |
| 1. Daily backtest | done | public evals `daily` 13/13 against the live API |
| 2. Stream | done | public evals `stream` 9/9 on the live stream |
| 3. Restart | done | public evals `restart` 3/3 after `kill -9` of engine, API and ingest |
| 4. Indicators on the stream | done | live RSI(14, 1min) within 0.02% of the API's; `sma`, `ema`, `rsi`, `roc`, `macd`, `bbands` |
| 5. Stream at scale | done | 5,100 rules of 300 users: 84,000 ticks/s end to end; 6,000 live alerts at p99 156 ms; engine runs as N shards |
| 6. Fundamentals | done | public evals `fundamentals` 3/3 |
| 7. Instruments under load | done | one call per symbol and endpoint a day, shared credit meter, waits out `429` |
| 8. News and earnings | done | earnings through `field`; `{"news": {}}` rules fire once per news item |
| 9. UI | done | served by the API at `/`: condition builder with templates, active rules with backtest, live alert feed |

Not verified: level 7 at the scale of thousands of instruments against the
live API (it is covered by unit tests and a small live run), and a real news
item arriving on its own during a test (checked with an item inserted by
hand).

## Run it

```sh
cp .env.example .env        # set TWELVEDATA_API_KEY; EVAL_TOKEN is optional
docker compose up -d --build
python3 evals/run_evals.py --url http://localhost:8080
```

The API listens on `:8080`. Kubernetes manifests and the local kind setup are
in [`deploy/k8s/`](deploy/k8s/).

```sh
go test -race ./...
golangci-lint run ./...
python3 scripts/loadtest.py http://localhost:8080 <eval token>
```

## How it is built

One binary, five run modes (`alertengine <mode>`), Postgres and Kafka
(Redpanda) between them:

```
Twelve Data WS ──> ws-ingest ──┐
POST /eval/ticks ──> api ──────┼──> Kafka topic "events" ─> engine ──> Postgres
rules API ─────────> api ──────┘    (12 partitions, keyed            (rule state, alerts,
                                     by symbol)                       offsets, one transaction)
Twelve Data REST <── daily ──> Postgres (daily candles, fundamentals, news, credits)
```

- `api`: rules CRUD, alerts, backtest, `/eval/ticks`, the UI. Stateless.
- `ws-ingest`: one WebSocket to Twelve Data, subscribed to exactly the
  symbols stream rules need (reconciled against Postgres every 2 s).
- `engine`: consumes ticks and rule changes, evaluates, writes alerts. Runs
  as one process or as several shards.
- `daily`: keeps daily candles, fundamentals and news fresh, evaluates daily
  and news rules.
- `migrate`: schema and topics, run once before the others.

Code is laid out by domain: `app/<domain>/{controller,service,repository,worker}`,
`main.go` has no logic, run modes are cobra commands in `cmd/`.

### How rules are found for a tick

Ticks and rule changes travel in the same Kafka topic, keyed by symbol, so
for one symbol they are totally ordered: the engine sees "rule added" before
any tick published after the rule was created. The engine keeps a map from
symbol to that symbol's state: last price, the indicator series someone
reads, and the list of rules attached to it. A tick is one map lookup and a
walk over that symbol's rules only; rules on other symbols are never touched.
An indicator is computed once per symbol and shared by every rule that reads
it, and is dropped when its last reader goes.

That topic, `events`, is the feed of everything that happens to a symbol,
and the engine is its processor. The API also writes a copy of every rule
change to a second topic, `rule-changes`, for readers that follow rules
without wanting the ticks. Nothing reads it yet: `ws-ingest` still learns
its symbols from Postgres.

Daily and news rules never reach the tick path: the `daily` worker picks them
from Postgres.

### How duplicate alerts are prevented

A firing is one conditional SQL statement:

```sql
WITH fired AS (
  UPDATE rule_state SET active = true, gen = gen + 1, seq = $3
  WHERE rule_id = $1 AND symbol = $2 AND NOT active AND seq < $3
  RETURNING gen)
INSERT INTO alerts (...) SELECT ... FROM fired ON CONFLICT DO NOTHING
```

- `seq` is the position of the tick in the log (`kafka offset * 1e6 + index
  in the message`), so replaying a tick after a crash updates no row and
  inserts no alert.
- The alert id is a hash of rule, symbol and `seq`, and `(rule_id, symbol,
  gen)` is unique: the same firing can only ever be one row.
- Alerts, rule state, indicator state and the Kafka offsets to resume from
  are committed in one Postgres transaction. After `kill -9` the engine is
  either before a batch or after it, never in between.
- The engine reads partitions by direct assignment with offsets stored in
  Postgres, not a consumer group, so it resumes immediately. Even a second
  engine running by mistake cannot create a duplicate: the guard is in the
  database, not in the process.

`POST /eval/ticks` goes through the same topic and the same code. The API
publishes the request as one message and answers `200` only after the engine
has committed its result; a tick older than the symbol's previous one rejects
the whole request.

Daily rules use the same statement with the candle's day number as `seq`.
News alerts derive their id from the news item.

### How credits are spent

Every REST call goes through one client and one meter. The meter is a row
per minute in Postgres (`api_credits`), so `api`, `engine` and `daily` share
one budget of 610 credits a minute:

- A call takes one credit before it is sent: on the hackathon key every
  endpoint costs one, fundamentals included. If the minute has none left,
  the caller waits for the next minute.
- Background refreshes leave 100 credits a minute for calls a user is
  waiting on (a backtest, a new stream indicator's history).
- On `429` the minute is marked spent for every process and the call is made
  again only in the next minute, at most three times.
- Daily candles are fetched once a day per symbol (500 candles, one credit),
  whatever the number of rules and users; indicators are computed locally
  from them. Fundamentals are fetched once a day per symbol and endpoint.
  Concurrent requests for the same thing share one call.
- A symbol the market does not know is remembered for the day instead of
  being asked for again.

### How the engine scales

Engines are shards of the topic. Of `ENGINE_SHARDS` engines, engine `i`
consumes the partitions whose number leaves `i` when divided by the count,
and on start loads only the state of the symbols that live there; the
producer and the engine share one partitioner, so they cannot disagree. In
Kubernetes the engine is a StatefulSet and the shard number is the pod's
ordinal (`engine-0`, `engine-1`, ...). No consumer group is involved: a
killed engine resumes its own partitions from the offsets in Postgres at
once, and the others never notice.

Checked on kind with three engines: public evals pass, the load script's
11,700 alerts arrive with no duplicates, `kill -9` of one engine leaves the
other two working and the restart check passes. If two engines ever read the
same partition by misconfiguration, they do the work twice but cannot create
a second alert: the firing is a conditional write.

The API is stateless and runs as many replicas as needed. `ws-ingest` and
`daily` are single processes: the stream allows few connections, and the
daily work is bounded by API credits, not CPU.

### Tests

```sh
go test -race ./...
TEST_DATABASE_URL='postgres://alertengine:alertengine@localhost:55432/alertengine?sslmode=disable' go test -race ./...
```

The second form also runs the tests of the stores on a real Postgres (the
one from Docker Compose will do): each test creates a database of its own
and drops it. They cover what only the database can guarantee: one alert
for a firing committed twice or by two engines at once, and one credit
budget shared by concurrent processes. CI runs them.

## Behaviour worth knowing

- **Tick time.** The live stream stamps every price with the start of its
  minute, although prices arrive about once a second. A live tick is
  recorded with the moment it was received, to the millisecond, kept inside
  the minute the stream put it in, so candles are exactly the market's.
  `EVAL:` ticks keep the timestamp they were sent with.
- **Candles.** A candle closes when the first tick of a later interval
  arrives; its close is the last tick before that. An interval without ticks
  makes no candle. A new stream indicator on a market symbol starts from 500
  candles of `/time_series`; `EVAL:` symbols have no warm-up.
- **Equal timestamps** on one symbol are accepted, in arrival order.
- **`field` paths** may start at the top of the endpoint's response
  (`earnings.earnings.0.surprise_prc`) or inside the key named after the
  endpoint (`statistics.valuations_metrics.trailing_pe`); both resolve.
- **`field`** supports `statistics`, `earnings`, `income_statement`,
  `balance_sheet`, `cash_flow`, `dividends`, `splits`, `profile`. A rule with
  a `field` is a daily rule; with an intraday indicator it is rejected.
- **Multi-output indicators.** `macd` takes `"output"`: `macd` (default),
  `macd_signal`, `macd_hist`; `bbands`: `upper_band`, `middle_band`
  (default), `lower_band`.
- **Daily rules live.** A new daily rule is first evaluated on the newest
  closed candle, then on each new one; `triggered_at` is the candle's date.
- **News rules.** `{"news": {}}` as the whole condition. The rule fires once
  for every press release about the symbol that appears after the rule was
  created; `values` carries the item's id and title.
- Errors are `{"error": "<path>: <reason>"}`.

## Limits

- All `EVAL:` symbols share one partition, so that a request touching
  several of them is applied as a whole; one engine carries all of them.
- A single hot symbol is not split: all its rules live in one engine.
- Changing the number of engines means restarting all of them (scale to 0
  first). Postgres stays the one place every engine writes to.
- Fundamentals are refreshed at up to about 500 calls a minute, so several
  thousand symbol-endpoint pairs take several minutes after midnight UTC.
- News is polled once a minute per symbol, so a news alert is up to about a
  minute and a half late.
