// Package worker reads the Twelve Data price stream and publishes its ticks.
package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/coder/websocket"

	"alertengine/app/event"
)

const (
	// The server accepts 100 client events a minute. One reconcile sends at
	// most a subscribe and an unsubscribe, so this interval stays under it.
	reconcileEvery = 2 * time.Second
	heartbeatEvery = 10 * time.Second
	pingTimeout    = 5 * time.Second
	maxBackoff     = 10 * time.Second
	readLimit      = 4 << 20
)

// Symbols says which symbols the stream must follow right now.
type Symbols interface {
	StreamSymbols(ctx context.Context) ([]string, error)
}

// Sender queues a message for the events topic without waiting for the broker.
type Sender interface {
	Send(ctx context.Context, e event.Envelope, failed func(error))
}

// Ingest keeps one WebSocket connection to Twelve Data, subscribed to
// exactly the symbols that stream rules need, and publishes every price it
// receives as a tick.
type Ingest struct {
	url     string
	apiKey  string
	symbols Symbols
	sender  Sender
	log     *slog.Logger

	reconcileEvery time.Duration
	heartbeatEvery time.Duration
	now            func() time.Time
}

// NewIngest returns an ingest worker for the stream at url.
func NewIngest(url, apiKey string, symbols Symbols, sender Sender, log *slog.Logger) *Ingest {
	return &Ingest{
		url: url, apiKey: apiKey, symbols: symbols, sender: sender, log: log,
		reconcileEvery: reconcileEvery, heartbeatEvery: heartbeatEvery, now: time.Now,
	}
}

// Run stays connected until ctx is cancelled, reconnecting with backoff and
// subscribing again after every drop.
func (w *Ingest) Run(ctx context.Context) error {
	backoff := time.Second
	for {
		started := time.Now()
		err := w.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if time.Since(started) > time.Minute {
			backoff = time.Second
		}
		w.log.Warn("stream disconnected, reconnecting", "error", err, "retry_in", backoff.String())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// session runs one connection until it fails.
func (w *Ingest) session(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	conn, _, err := websocket.Dial(ctx, w.url, &websocket.DialOptions{
		HTTPHeader: http.Header{"X-TD-APIKEY": []string{w.apiKey}},
	})
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(readLimit)
	w.log.Info("stream connected")

	// A new connection starts with no subscriptions, so with new routes.
	routes := newRoutes()
	failed := make(chan error, 2)
	go func() { failed <- w.read(ctx, conn, routes) }()
	go func() { failed <- w.maintain(ctx, conn, routes) }()
	return <-failed
}

// message is any server message; the fields used depend on Event.
type message struct {
	Event     string       `json:"event"`
	Symbol    string       `json:"symbol"`
	Exchange  string       `json:"exchange"`
	Price     float64      `json:"price"`
	Timestamp int64        `json:"timestamp"`
	Status    string       `json:"status"`
	Success   []instrument `json:"success"`
	Fails     []instrument `json:"fails"`
	Message   string       `json:"message"`
}

func (w *Ingest) read(ctx context.Context, conn *websocket.Conn, routes *routes) error {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		var msg message
		if err := json.Unmarshal(data, &msg); err != nil {
			w.log.Warn("skipped an unreadable stream message", "error", err)
			continue
		}

		switch msg.Event {
		case "price":
			if msg.Symbol == "" || msg.Timestamp <= 0 {
				continue
			}
			at := tickTime(unixTime(msg.Timestamp), w.now())
			// One price may answer several subscriptions: the symbol by
			// itself and the symbol on that exchange.
			for _, name := range routes.targets(msg.Symbol, msg.Exchange) {
				tick := event.Tick{Symbol: name, Price: msg.Price, Timestamp: at}
				w.sender.Send(ctx, event.Envelope{Type: event.TypeTicks, Ticks: []event.Tick{tick}}, func(err error) {
					w.log.Error("tick not published", "symbol", tick.Symbol, "error", err)
				})
			}
		case "subscribe-status":
			failed, ok := routes.answered(msg.Success, msg.Fails)
			if !ok {
				w.log.Warn("stream answered a subscription that was not asked for", "accepted", msg.Success, "refused", msg.Fails)
			}
			if len(failed) > 0 {
				w.log.Warn("stream refused symbols: rules on them will not fire", "symbols", failed, "status", msg.Status)
			}
		case "heartbeat":
		default:
			if msg.Status == "error" || msg.Message != "" {
				w.log.Warn("stream message", "event", msg.Event, "status", msg.Status, "message", msg.Message)
			}
		}
	}
}

// maintain keeps the subscription equal to the wanted symbols and the
// connection alive.
func (w *Ingest) maintain(ctx context.Context, conn *websocket.Conn, routes *routes) error {
	subscribed := make(map[string]bool)
	if err := w.reconcile(ctx, conn, subscribed, routes); err != nil {
		return err
	}

	reconcile := time.NewTicker(w.reconcileEvery)
	defer reconcile.Stop()
	heartbeat := time.NewTicker(w.heartbeatEvery)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-reconcile.C:
			if err := w.reconcile(ctx, conn, subscribed, routes); err != nil {
				return err
			}
		case <-heartbeat.C:
			if err := send(ctx, conn, map[string]any{"action": "heartbeat"}); err != nil {
				return err
			}
			// The protocol heartbeat has no documented reply, so a ping
			// is what detects a dead connection.
			pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
			err := conn.Ping(pingCtx)
			cancel()
			if err != nil {
				return fmt.Errorf("ping: %w", err)
			}
		}
	}
}

func (w *Ingest) reconcile(ctx context.Context, conn *websocket.Conn, subscribed map[string]bool, routes *routes) error {
	wanted, err := w.symbols.StreamSymbols(ctx)
	if err != nil {
		// Keep what is subscribed and try again next time: a database
		// hiccup must not drop the stream.
		w.log.Error("could not read wanted symbols", "error", err)
		return nil
	}

	wantedSet := make(map[string]bool, len(wanted))
	var add, remove []string
	for _, symbol := range wanted {
		wantedSet[symbol] = true
		if !subscribed[symbol] {
			add = append(add, symbol)
		}
	}
	for symbol := range subscribed {
		if !wantedSet[symbol] {
			remove = append(remove, symbol)
		}
	}

	// Plain names and names with an exchange go in separate requests: the
	// answer to the plain ones is what tells their default exchanges.
	sort.Strings(add)
	var plain, named []string
	for _, name := range add {
		if isPlain(name) {
			plain = append(plain, name)
		} else {
			named = append(named, name)
		}
	}
	for _, names := range [][]string{plain, named} {
		if len(names) == 0 {
			continue
		}
		// Recorded before it is sent, so the answer cannot come first.
		routes.subscribing(names)
		if err := send(ctx, conn, action("subscribe", names)); err != nil {
			return err
		}
		for _, name := range names {
			subscribed[name] = true
		}
		w.log.Info("subscribe requested", "symbols", names, "total", len(subscribed))
	}
	if len(remove) > 0 {
		sort.Strings(remove)
		if err := send(ctx, conn, action("unsubscribe", remove)); err != nil {
			return err
		}
		routes.unsubscribed(remove)
		for _, symbol := range remove {
			delete(subscribed, symbol)
		}
		w.log.Info("unsubscribed", "symbols", remove, "total", len(subscribed))
	}
	return nil
}

func action(name string, symbols []string) map[string]any {
	return map[string]any{"action": name, "params": map[string]string{"symbols": strings.Join(symbols, ",")}}
}

func send(ctx context.Context, conn *websocket.Conn, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	if err := conn.Write(ctx, websocket.MessageText, data); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}

// tickTime is the time a tick is recorded with. The stream stamps every
// price with the start of its minute, so a tick's own timestamp cannot tell
// two ticks of one minute apart. Such a tick takes the moment it was
// received, to the millisecond, kept inside the minute the stream put it in:
// its candle stays the one the market gives it. A timestamp that is already
// finer than a minute is used as it is.
func tickTime(stamped, received time.Time) time.Time {
	if !stamped.Equal(stamped.Truncate(time.Minute)) {
		return stamped
	}
	received = received.UTC().Truncate(time.Millisecond)
	last := stamped.Add(time.Minute - time.Millisecond)
	switch {
	case received.Before(stamped):
		return stamped
	case received.After(last):
		return last
	}
	return received
}

// unixTime reads a UNIX timestamp given in seconds or, if it is too large
// for that, milliseconds.
func unixTime(value int64) time.Time {
	if value > 100_000_000_000 {
		return time.UnixMilli(value).UTC()
	}
	return time.Unix(value, 0).UTC()
}
