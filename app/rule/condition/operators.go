package condition

// operator compares the two sides of a comparison. test receives the values
// at the previous and the current tick or candle; needsPrev says whether the
// previous values are read at all, so a comparison without history is false
// for crossing operators and unaffected for the rest.
type operator struct {
	needsPrev bool
	test      func(prevLeft, prevRight, curLeft, curRight float64) bool
}

// operators is the registry: add an operator here and it is accepted by
// validation and evaluated everywhere.
var operators = map[string]operator{
	"gt":  {test: func(_, _, l, r float64) bool { return l > r }},
	"gte": {test: func(_, _, l, r float64) bool { return l >= r }},
	"lt":  {test: func(_, _, l, r float64) bool { return l < r }},
	"lte": {test: func(_, _, l, r float64) bool { return l <= r }},
	"crosses_above": {needsPrev: true, test: func(pl, pr, l, r float64) bool {
		return pl <= pr && l > r
	}},
	"crosses_below": {needsPrev: true, test: func(pl, pr, l, r float64) bool {
		return pl >= pr && l < r
	}},
}
