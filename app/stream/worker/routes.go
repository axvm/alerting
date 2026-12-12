package worker

import (
	"strings"
	"sync"
)

// A subscription name is a symbol as a rule gives it: "BTC/USD", or
// "BTC/USD:Coinbase Pro" for one exchange. The stream reports prices with
// the symbol and the exchange apart, so routes says which names a price
// belongs to.
//
// A plain name means the stream's default exchange for the symbol. Which one
// that is only matters when the same symbol is also followed on a named
// exchange; then it is taken from the stream's answer to the subscription.
type routes struct {
	mu    sync.Mutex
	plain map[string]bool
	// named maps a symbol to the names that follow it on a given exchange.
	named map[string][]string
	// defaults maps a symbol to the exchange its plain name stands for,
	// once the stream has said so.
	defaults map[string]string
	// pending holds the subscribe requests the stream has not answered yet,
	// oldest first: answers come in the order of the requests.
	pending []request
}

type request struct {
	plain   bool
	symbols map[string]bool
}

func newRoutes() *routes {
	return &routes{plain: make(map[string]bool), named: make(map[string][]string), defaults: make(map[string]string)}
}

// splitName cuts a name into its symbol and exchange; the exchange is empty
// for a plain name.
func splitName(name string) (symbol, exchange string) {
	if i := strings.LastIndexByte(name, ':'); i > 0 && i < len(name)-1 {
		return name[:i], name[i+1:]
	}
	return name, ""
}

// isPlain reports whether the name has no exchange.
func isPlain(name string) bool {
	_, exchange := splitName(name)
	return exchange == ""
}

// subscribing records a subscribe request about to be sent. All names must
// be of one kind: plain, or with an exchange.
func (r *routes) subscribing(names []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	req := request{plain: isPlain(names[0]), symbols: make(map[string]bool, len(names))}
	for _, name := range names {
		symbol, exchange := splitName(name)
		req.symbols[symbol] = true
		if exchange == "" {
			r.plain[symbol] = true
		} else {
			r.named[symbol] = append(r.named[symbol], name)
		}
	}
	r.pending = append(r.pending, req)
}

// unsubscribed forgets names the stream no longer sends.
func (r *routes) unsubscribed(names []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, name := range names {
		symbol, exchange := splitName(name)
		if exchange == "" {
			delete(r.plain, symbol)
			delete(r.defaults, symbol)
			continue
		}
		kept := r.named[symbol][:0]
		for _, other := range r.named[symbol] {
			if other != name {
				kept = append(kept, other)
			}
		}
		if len(kept) == 0 {
			delete(r.named, symbol)
		} else {
			r.named[symbol] = kept
		}
	}
}

// instrument is a symbol on an exchange, as the stream names it.
type instrument struct {
	Symbol   string `json:"symbol"`
	Exchange string `json:"exchange"`
}

// answered takes the stream's answer to the oldest unanswered subscribe
// request. From the answer to a request for plain names it learns their
// default exchanges. ok is false when the answer does not fit the request,
// which means answers and requests are out of step: nothing is learned from
// it or from the answers still owed.
//
// The stream also "refuses" an instrument it is already sending, as when
// BTC/USD is followed and BTC/USD:Binance, the same thing, is asked for.
// Those are not failures; failed lists the refusals that are.
func (r *routes) answered(accepted, refused []instrument) (failed []instrument, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.pending) == 0 {
		return refused, false
	}
	req := r.pending[0]
	r.pending = r.pending[1:]
	for _, list := range [][]instrument{accepted, refused} {
		for _, in := range list {
			if !req.symbols[in.Symbol] {
				r.pending = nil
				return refused, false
			}
		}
	}
	duplicates := make([]instrument, 0, len(refused))
	for _, in := range refused {
		if r.alreadySent(in, req.plain) {
			duplicates = append(duplicates, in)
		} else {
			failed = append(failed, in)
		}
	}
	if req.plain {
		// A refusal of something already being sent names the default
		// exchange just as an acceptance does.
		for _, list := range [][]instrument{accepted, duplicates} {
			for _, in := range list {
				if in.Exchange != "" {
					r.defaults[in.Symbol] = in.Exchange
				}
			}
		}
	}
	return failed, true
}

// alreadySent reports whether a subscription other than the request being
// answered already brings the instrument's prices. For a request for plain
// names that is a name with the instrument's exchange; for a request for
// names with exchanges it is the plain name, when the exchange is its
// default. The caller holds the lock.
func (r *routes) alreadySent(in instrument, plainRequest bool) bool {
	if in.Exchange == "" {
		return false
	}
	if !plainRequest {
		deflt, known := r.defaults[in.Symbol]
		return r.plain[in.Symbol] && known && strings.EqualFold(deflt, in.Exchange)
	}
	for _, name := range r.named[in.Symbol] {
		if _, exchange := splitName(name); strings.EqualFold(exchange, in.Exchange) {
			return true
		}
	}
	return false
}

// targets returns the names a price for the symbol on the exchange belongs
// to: the name with that exchange, and the plain name when the exchange is
// its default.
func (r *routes) targets(symbol, exchange string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, name := range r.named[symbol] {
		if _, wanted := splitName(name); strings.EqualFold(wanted, exchange) {
			out = append(out, name)
		}
	}
	if !r.plain[symbol] {
		return out
	}
	deflt, known := r.defaults[symbol]
	switch {
	case exchange == "", len(r.named[symbol]) == 0:
		// Nothing to tell apart: the symbol is followed in one way only.
		out = append(out, symbol)
	case known && strings.EqualFold(deflt, exchange):
		out = append(out, symbol)
	case !known && len(out) == 0:
		// The default is not known yet and no named exchange claims the
		// price, so it can only be the plain name's.
		out = append(out, symbol)
	}
	return out
}
