// Package service evaluates rules on daily candles.
package service

import (
	"errors"
	"time"

	"alertengine/app/indicator"
	"alertengine/app/market"
	"alertengine/app/rule/condition"
)

// ErrNotDaily means the rule reads intraday candles, which daily data cannot
// provide.
var ErrNotDaily = errors.New("the rule uses an intraday indicator; a backtest runs on daily candles, so use interval 1day or price")

// Day is a symbol at the close of one trading day.
type Day struct {
	Date   time.Time
	Values Values
}

// Values holds operand values by operand key.
type Values map[string]float64

// Lookup implements condition.Snapshot.
func (v Values) Lookup(key string) (float64, bool) {
	value, ok := v[key]
	return value, ok
}

// Firing is a rule firing on a day.
type Firing struct {
	Date   time.Time
	Values map[string]float64
}

// BuildDays computes, for each candle, the value of every operand the
// condition reads: price is the close, an indicator is computed over the
// candles up to and including that day, and a field is its current value
// from fields, the same on every day.
func BuildDays(cond *condition.Condition, candles []market.Candle, fields Values) ([]Day, error) {
	type series struct {
		key  string
		calc indicator.Calculator
	}
	var indicators []series
	price := false
	for _, operand := range cond.Operands() {
		switch o := operand.(type) {
		case condition.Price:
			price = true
		case condition.Indicator:
			if o.Interval != condition.DailyInterval {
				return nil, ErrNotDaily
			}
			calc, err := indicator.New(o.Name, o.Params)
			if err != nil {
				return nil, err
			}
			indicators = append(indicators, series{key: o.Key(), calc: calc})
		}
	}

	days := make([]Day, len(candles))
	for i, candle := range candles {
		values := make(Values, len(indicators)+len(fields)+1)
		for key, value := range fields {
			values[key] = value
		}
		if price {
			values[condition.PriceKey] = candle.Close
		}
		for _, s := range indicators {
			s.calc.Update(candle.Close)
			if v, ok := s.calc.Value(); ok {
				values[s.key] = v
			}
		}
		days[i] = Day{Date: candle.Start, Values: values}
	}
	return days, nil
}

// Replay returns the days within the last window days on which the rule
// would have fired. A rule fires when its condition turns true; the day
// before the window sets whether it was already true going in.
func Replay(cond *condition.Condition, days []Day, window int) []Firing {
	at := func(i int) Values {
		if i < 0 {
			return Values{}
		}
		return days[i].Values
	}

	start := max(0, len(days)-window)
	active := start > 0 && cond.Eval(at(start-2), at(start-1))

	var firings []Firing
	for i := start; i < len(days); i++ {
		now := cond.Eval(at(i-1), at(i))
		if now && !active {
			firings = append(firings, Firing{Date: days[i].Date, Values: cond.Values(at(i))})
		}
		active = now
	}
	return firings
}
