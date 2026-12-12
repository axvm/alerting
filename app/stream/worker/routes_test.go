package worker

import (
	"slices"
	"testing"
)

func names(r *routes, symbol, exchange string) []string {
	got := r.targets(symbol, exchange)
	slices.Sort(got)
	return got
}

func TestAPlainSymbolGetsItsPricesWhateverTheExchangeIsCalled(t *testing.T) {
	r := newRoutes()
	r.subscribing([]string{"BTC/USD", "EUR/USD"})

	// Before the stream has answered, with its answer, and for a price
	// that names no exchange at all.
	for _, exchange := range []string{"Binance", ""} {
		if got := names(r, "BTC/USD", exchange); !slices.Equal(got, []string{"BTC/USD"}) {
			t.Fatalf("price on %q went to %v, want BTC/USD", exchange, got)
		}
	}
	r.answered([]instrument{{"BTC/USD", "Binance"}, {"EUR/USD", "PHYSICAL CURRENCY"}}, nil)
	if got := names(r, "BTC/USD", "Binance"); !slices.Equal(got, []string{"BTC/USD"}) {
		t.Fatalf("after the answer the price went to %v, want BTC/USD", got)
	}
	if got := names(r, "ETH/USD", "Binance"); len(got) != 0 {
		t.Fatalf("a symbol nobody follows went to %v", got)
	}
}

func TestAPriceGoesToTheNameWithItsExchange(t *testing.T) {
	r := newRoutes()
	r.subscribing([]string{"BTC/USD:Coinbase Pro"})
	r.answered([]instrument{{"BTC/USD", "Coinbase Pro"}}, nil)

	if got := names(r, "BTC/USD", "Coinbase Pro"); !slices.Equal(got, []string{"BTC/USD:Coinbase Pro"}) {
		t.Fatalf("got %v, want the Coinbase Pro name", got)
	}
	// The stream and the rule may spell the exchange in different case.
	if got := names(r, "BTC/USD", "COINBASE PRO"); !slices.Equal(got, []string{"BTC/USD:Coinbase Pro"}) {
		t.Fatalf("case of the exchange decided the route: %v", got)
	}
	if got := names(r, "BTC/USD", "Binance"); len(got) != 0 {
		t.Fatalf("a Binance price went to %v: nobody follows BTC/USD there", got)
	}
}

func TestPlainAndNamedOnOneSymbolAreToldApartByTheDefaultExchange(t *testing.T) {
	r := newRoutes()
	r.subscribing([]string{"BTC/USD"})
	r.subscribing([]string{"BTC/USD:Binance", "BTC/USD:Coinbase Pro"})
	r.answered([]instrument{{"BTC/USD", "Binance"}}, nil)
	r.answered([]instrument{{"BTC/USD", "Binance"}, {"BTC/USD", "Coinbase Pro"}}, nil)

	// Binance is the default: the plain name and the Binance name both
	// take the price. Coinbase Pro is not: only its own name does.
	if got := names(r, "BTC/USD", "Binance"); !slices.Equal(got, []string{"BTC/USD", "BTC/USD:Binance"}) {
		t.Fatalf("Binance price went to %v", got)
	}
	if got := names(r, "BTC/USD", "Coinbase Pro"); !slices.Equal(got, []string{"BTC/USD:Coinbase Pro"}) {
		t.Fatalf("Coinbase Pro price went to %v: it must not reach the plain name", got)
	}
}

func TestBeforeTheDefaultIsKnownThePlainNameTakesWhatNoExchangeClaims(t *testing.T) {
	r := newRoutes()
	r.subscribing([]string{"BTC/USD"})
	r.subscribing([]string{"BTC/USD:Coinbase Pro"})

	if got := names(r, "BTC/USD", "Binance"); !slices.Equal(got, []string{"BTC/USD"}) {
		t.Fatalf("unclaimed price went to %v, want the plain name", got)
	}
	if got := names(r, "BTC/USD", "Coinbase Pro"); !slices.Equal(got, []string{"BTC/USD:Coinbase Pro"}) {
		t.Fatalf("claimed price went to %v", got)
	}
}

func TestUnsubscribedNamesGetNothing(t *testing.T) {
	r := newRoutes()
	r.subscribing([]string{"BTC/USD"})
	r.subscribing([]string{"BTC/USD:Binance", "BTC/USD:Coinbase Pro"})
	r.answered([]instrument{{"BTC/USD", "Binance"}}, nil)
	r.answered([]instrument{{"BTC/USD", "Binance"}, {"BTC/USD", "Coinbase Pro"}}, nil)

	r.unsubscribed([]string{"BTC/USD", "BTC/USD:Coinbase Pro"})
	if got := names(r, "BTC/USD", "Binance"); !slices.Equal(got, []string{"BTC/USD:Binance"}) {
		t.Fatalf("after unsubscribing, a Binance price went to %v", got)
	}
	if got := names(r, "BTC/USD", "Coinbase Pro"); len(got) != 0 {
		t.Fatalf("after unsubscribing, a Coinbase Pro price went to %v", got)
	}
}

// If an answer does not fit the request it is matched with, answers and
// requests are out of step. Learning a default from such an answer could
// cut a plain symbol off from its prices, so nothing is learned.
func TestAnAnswerThatDoesNotFitItsRequestTeachesNothing(t *testing.T) {
	r := newRoutes()
	r.subscribing([]string{"BTC/USD"})
	r.subscribing([]string{"BTC/USD:Coinbase Pro"})

	if _, ok := r.answered([]instrument{{"ETH/USD", "Binance"}}, nil); ok {
		t.Fatal("an answer about a symbol that was not asked for was accepted")
	}
	// The answer still owed is not trusted either.
	if _, ok := r.answered([]instrument{{"BTC/USD", "Coinbase Pro"}}, nil); ok {
		t.Fatal("an answer was matched to a request after the two went out of step")
	}
	if got := names(r, "BTC/USD", "Binance"); !slices.Equal(got, []string{"BTC/USD"}) {
		t.Fatalf("the plain name lost its prices: %v", got)
	}
	if _, ok := r.answered(nil, nil); ok {
		t.Fatal("an answer with no request owed was accepted")
	}
}

// The stream refuses an instrument it already sends. That is how it answers
// BTC/USD:Binance when BTC/USD, the same thing, is followed, and the other
// way round. Neither is a failure, and the second case still has to teach
// the plain name its exchange, or the named one would take all its prices.
func TestARefusalOfWhatIsAlreadySentIsNotAFailure(t *testing.T) {
	r := newRoutes()
	r.subscribing([]string{"BTC/USD"})
	r.answered([]instrument{{"BTC/USD", "Binance"}}, nil)
	r.subscribing([]string{"BTC/USD:Binance", "BTC/USD:Kraken"})
	failed, ok := r.answered(nil, []instrument{{"BTC/USD", "Binance"}, {"BTC/USD", "Kraken"}})
	if !ok || len(failed) != 1 || failed[0].Exchange != "Kraken" {
		t.Fatalf("failed = %v, ok %v; want Kraken alone: Binance is already being sent", failed, ok)
	}
	if got := names(r, "BTC/USD", "Binance"); !slices.Equal(got, []string{"BTC/USD", "BTC/USD:Binance"}) {
		t.Fatalf("a Binance price went to %v, want both names", got)
	}

	// The other order: the exchange was named first, the plain name later.
	r = newRoutes()
	r.subscribing([]string{"BTC/USD:Binance", "BTC/USD:Coinbase Pro"})
	r.answered([]instrument{{"BTC/USD", "Binance"}, {"BTC/USD", "Coinbase Pro"}}, nil)
	r.subscribing([]string{"BTC/USD"})
	failed, ok = r.answered(nil, []instrument{{"BTC/USD", "Binance"}})
	if !ok || len(failed) != 0 {
		t.Fatalf("failed = %v, ok %v; want no failure", failed, ok)
	}
	if got := names(r, "BTC/USD", "Binance"); !slices.Equal(got, []string{"BTC/USD", "BTC/USD:Binance"}) {
		t.Fatalf("a Binance price went to %v, want both names", got)
	}
	if got := names(r, "BTC/USD", "Coinbase Pro"); !slices.Equal(got, []string{"BTC/USD:Coinbase Pro"}) {
		t.Fatalf("a Coinbase Pro price went to %v", got)
	}
}

func TestARefusalOfAnUnknownSymbolIsAFailure(t *testing.T) {
	r := newRoutes()
	r.subscribing([]string{"BTC/USDT", "EUR/USD"})
	failed, ok := r.answered([]instrument{{"EUR/USD", ""}}, []instrument{{"BTC/USDT", ""}})
	if !ok || len(failed) != 1 || failed[0].Symbol != "BTC/USDT" {
		t.Fatalf("failed = %v, ok %v; want BTC/USDT", failed, ok)
	}
}

func TestSplitName(t *testing.T) {
	for name, want := range map[string][2]string{
		"BTC/USD":              {"BTC/USD", ""},
		"BTC/USD:Coinbase Pro": {"BTC/USD", "Coinbase Pro"},
		"AAPL:NASDAQ":          {"AAPL", "NASDAQ"},
		"AAPL:":                {"AAPL:", ""},
	} {
		if symbol, exchange := splitName(name); symbol != want[0] || exchange != want[1] {
			t.Errorf("%q split into %q and %q, want %q and %q", name, symbol, exchange, want[0], want[1])
		}
	}
}
