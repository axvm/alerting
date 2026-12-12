package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"alertengine/app/event"
)

// fakeStream is a WebSocket server that records what the client sends and
// lets the test push messages and drop connections.
type fakeStream struct {
	t        *testing.T
	server   *httptest.Server
	received chan string
	apiKeys  chan string
	conns    chan *websocket.Conn
}

func newFakeStream(t *testing.T) *fakeStream {
	f := &fakeStream{t: t, received: make(chan string, 100), apiKeys: make(chan string, 10), conns: make(chan *websocket.Conn, 10)}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		f.apiKeys <- r.Header.Get("X-TD-APIKEY")
		f.conns <- conn
		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			f.received <- string(data)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeStream) url() string { return "ws" + strings.TrimPrefix(f.server.URL, "http") }

// next returns the next client message that is not a heartbeat.
func (f *fakeStream) next() map[string]any {
	f.t.Helper()
	for {
		select {
		case raw := <-f.received:
			var msg map[string]any
			if err := json.Unmarshal([]byte(raw), &msg); err != nil {
				f.t.Fatalf("client sent invalid JSON: %s", raw)
			}
			if msg["action"] == "heartbeat" {
				continue
			}
			return msg
		case <-time.After(3 * time.Second):
			f.t.Fatal("timed out waiting for a client message")
			return nil
		}
	}
}

func (f *fakeStream) conn() *websocket.Conn {
	f.t.Helper()
	select {
	case conn := <-f.conns:
		return conn
	case <-time.After(3 * time.Second):
		f.t.Fatal("timed out waiting for a connection")
		return nil
	}
}

type wantedSymbols struct {
	mu      sync.Mutex
	symbols []string
}

func (w *wantedSymbols) set(symbols ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.symbols = symbols
}

func (w *wantedSymbols) StreamSymbols(context.Context) ([]string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.symbols...), nil
}

type sentTicks chan event.Tick

func (s sentTicks) Send(_ context.Context, e event.Envelope, _ func(error)) {
	for _, tick := range e.Ticks {
		s <- tick
	}
}

func startIngest(t *testing.T, stream *fakeStream, wanted *wantedSymbols) sentTicks {
	ticks := make(sentTicks, 100)
	ingest := NewIngest(stream.url(), "secret-key", wanted, ticks, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ingest.reconcileEvery = 20 * time.Millisecond
	ingest.heartbeatEvery = 50 * time.Millisecond
	// Ticks are stamped with the time they arrive, kept inside the minute
	// the stream names. A fixed clock at the start of the minute the tests
	// use keeps their timestamps the same whenever the tests run.
	ingest.now = func() time.Time { return time.Unix(1797087600, 0) }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ingest.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return ticks
}

func symbolsOf(msg map[string]any) string {
	params, _ := msg["params"].(map[string]any)
	symbols, _ := params["symbols"].(string)
	return symbols
}

func TestIngestSubscribesAndPublishesTicks(t *testing.T) {
	stream := newFakeStream(t)
	wanted := &wantedSymbols{}
	wanted.set("EUR/USD", "BTC/USD")
	ticks := startIngest(t, stream, wanted)

	conn := stream.conn()
	if key := <-stream.apiKeys; key != "secret-key" {
		t.Fatalf("API key header = %q", key)
	}
	if msg := stream.next(); msg["action"] != "subscribe" || symbolsOf(msg) != "BTC/USD,EUR/USD" {
		t.Fatalf("first message = %v, want one subscribe for both symbols", msg)
	}

	ctx := context.Background()
	for _, raw := range []string{
		`{"event":"subscribe-status","status":"ok","success":[{"symbol":"BTC/USD"}],"fails":[]}`,
		`{"event":"price","symbol":"BTC/USD","currency_base":"Bitcoin","timestamp":1797087600,"price":50123.5}`,
		`not json`,
		`{"event":"price","symbol":"EUR/USD","timestamp":1797087601,"price":1.0852}`,
	} {
		if err := conn.Write(ctx, websocket.MessageText, []byte(raw)); err != nil {
			t.Fatal(err)
		}
	}

	first, second := <-ticks, <-ticks
	if first.Symbol != "BTC/USD" || first.Price != 50123.5 || !first.Timestamp.Equal(time.Unix(1797087600, 0)) {
		t.Fatalf("first tick = %+v", first)
	}
	if second.Symbol != "EUR/USD" || second.Price != 1.0852 {
		t.Fatalf("second tick = %+v", second)
	}
}

// A rule may name an exchange. The stream reports the symbol and the
// exchange apart, and each price must reach the rules it is for: the plain
// symbol means the default exchange only.
func TestIngestRoutesPricesByExchange(t *testing.T) {
	stream := newFakeStream(t)
	wanted := &wantedSymbols{}
	wanted.set("BTC/USD:Coinbase Pro", "BTC/USD")
	ticks := startIngest(t, stream, wanted)
	conn := stream.conn()

	// Plain names and names with an exchange are asked for apart.
	if msg := stream.next(); msg["action"] != "subscribe" || symbolsOf(msg) != "BTC/USD" {
		t.Fatalf("first message = %v, want a subscribe for the plain symbol", msg)
	}
	if msg := stream.next(); msg["action"] != "subscribe" || symbolsOf(msg) != "BTC/USD:Coinbase Pro" {
		t.Fatalf("second message = %v, want a subscribe for the symbol on its exchange, spelled as the rule has it", msg)
	}

	ctx := context.Background()
	for _, raw := range []string{
		`{"event":"subscribe-status","status":"ok","success":[{"symbol":"BTC/USD","exchange":"Binance"}],"fails":null}`,
		`{"event":"subscribe-status","status":"ok","success":[{"symbol":"BTC/USD","exchange":"Coinbase Pro"}],"fails":null}`,
		`{"event":"price","symbol":"BTC/USD","exchange":"Coinbase Pro","timestamp":1797087600,"price":48090}`,
		`{"event":"price","symbol":"BTC/USD","exchange":"Binance","timestamp":1797087600,"price":48100}`,
	} {
		if err := conn.Write(ctx, websocket.MessageText, []byte(raw)); err != nil {
			t.Fatal(err)
		}
	}

	first, second := <-ticks, <-ticks
	if first.Symbol != "BTC/USD:Coinbase Pro" || first.Price != 48090 {
		t.Fatalf("the Coinbase Pro price became %+v, want a tick for BTC/USD:Coinbase Pro", first)
	}
	if second.Symbol != "BTC/USD" || second.Price != 48100 {
		t.Fatalf("the Binance price became %+v, want a tick for the plain BTC/USD", second)
	}
	select {
	case extra := <-ticks:
		t.Fatalf("a price reached a third subscription: %+v", extra)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestIngestFollowsRuleChanges(t *testing.T) {
	stream := newFakeStream(t)
	wanted := &wantedSymbols{}
	wanted.set("EUR/USD")
	startIngest(t, stream, wanted)
	stream.conn()

	if msg := stream.next(); msg["action"] != "subscribe" || symbolsOf(msg) != "EUR/USD" {
		t.Fatalf("got %v", msg)
	}
	wanted.set("EUR/USD", "ETH/USD")
	if msg := stream.next(); msg["action"] != "subscribe" || symbolsOf(msg) != "ETH/USD" {
		t.Fatalf("after a rule on a new symbol: got %v, want a subscribe for only that symbol", msg)
	}
	wanted.set("ETH/USD")
	if msg := stream.next(); msg["action"] != "unsubscribe" || symbolsOf(msg) != "EUR/USD" {
		t.Fatalf("after the last rule on a symbol is gone: got %v, want an unsubscribe for it", msg)
	}
}

func TestIngestResubscribesAfterADrop(t *testing.T) {
	stream := newFakeStream(t)
	wanted := &wantedSymbols{}
	wanted.set("BTC/USD")
	ticks := startIngest(t, stream, wanted)

	first := stream.conn()
	stream.next()
	_ = first.CloseNow()

	second := stream.conn()
	if msg := stream.next(); msg["action"] != "subscribe" || symbolsOf(msg) != "BTC/USD" {
		t.Fatalf("after reconnect: got %v, want the subscription again", msg)
	}
	if err := second.Write(context.Background(), websocket.MessageText, []byte(`{"event":"price","symbol":"BTC/USD","timestamp":1797087700,"price":50200}`)); err != nil {
		t.Fatal(err)
	}
	if tick := <-ticks; tick.Price != 50200 {
		t.Fatalf("tick after reconnect = %+v", tick)
	}
}

func TestTickTime(t *testing.T) {
	minute := time.Date(2026, 12, 12, 11, 25, 0, 0, time.UTC)
	cases := []struct {
		name              string
		stamped, received time.Time
		want              time.Time
	}{
		{"minute stamp takes the receive time to the millisecond",
			minute, minute.Add(47*time.Second + 123456789*time.Nanosecond), minute.Add(47*time.Second + 123*time.Millisecond)},
		{"received just after the minute ended stays in its minute",
			minute, minute.Add(time.Minute + 10*time.Millisecond), minute.Add(time.Minute - time.Millisecond)},
		{"received before the stamp, as with a slow local clock, keeps the stamp",
			minute, minute.Add(-200 * time.Millisecond), minute},
		{"a stamp finer than a minute is the tick's own time",
			minute.Add(7 * time.Second), minute.Add(9 * time.Second), minute.Add(7 * time.Second)},
		{"a millisecond stamp is kept too",
			minute.Add(7*time.Second + 250*time.Millisecond), minute.Add(9 * time.Second), minute.Add(7*time.Second + 250*time.Millisecond)},
	}
	for _, tc := range cases {
		if got := tickTime(tc.stamped, tc.received); !got.Equal(tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
		if got := tickTime(tc.stamped, tc.received); !got.Truncate(time.Minute).Equal(tc.stamped.Truncate(time.Minute)) {
			t.Errorf("%s: %v left the tick's minute", tc.name, got)
		}
	}
}
