// Package indicator computes technical indicators incrementally from candle
// closes. The same calculators serve the stream, fed one closed candle at a
// time, and daily rules, fed a symbol's daily history.
//
// A calculator's exported fields are its whole state: it survives a restart
// by being marshalled to JSON and unmarshalled into a calculator built with
// the same parameters.
package indicator

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Calculator is one indicator series.
type Calculator interface {
	// Update feeds the close of the next closed candle.
	Update(closePrice float64)
	// Value is the indicator after the last update; false until it has seen
	// enough candles.
	Value() (float64, bool)
}

// builders is the registry: add an indicator here and rules may use it on
// the stream and in daily rules alike.
var builders = map[string]func(p *params) Calculator{
	"sma": func(p *params) Calculator { return &SMA{N: p.period("time_period", 9)} },
	"ema": func(p *params) Calculator { return &EMA{N: p.period("time_period", 9)} },
	"rsi": func(p *params) Calculator { return &RSI{N: p.period("time_period", 14)} },
	"roc": func(p *params) Calculator { return &ROC{N: p.period("time_period", 9)} },
	"macd": func(p *params) Calculator {
		return &MACD{
			Fast:   EMA{N: p.period("fast_period", 12)},
			Slow:   EMA{N: p.period("slow_period", 26)},
			Signal: EMA{N: p.period("signal_period", 9)},
			Output: p.choice("output", "macd", "macd", "macd_signal", "macd_hist"),
		}
	},
	"bbands": func(p *params) Calculator {
		p.choice("ma_type", "SMA", "SMA")
		return &BBands{
			Mean:   SMA{N: p.period("time_period", 20)},
			SD:     p.number("sd", 2),
			Output: p.choice("output", "middle_band", "upper_band", "middle_band", "lower_band"),
		}
	},
}

// Names lists the supported indicators.
func Names() []string {
	names := make([]string, 0, len(builders))
	for name := range builders {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// ParamError is a parameter the caller must fix.
type ParamError struct {
	// Param is the offending parameter, or "name" for an unknown indicator.
	Param  string
	Reason string
}

func (e *ParamError) Error() string { return e.Param + ": " + e.Reason }

// New builds a calculator from an indicator name and its parameters as
// written in a rule. A failure is always a *ParamError.
func New(name string, raw map[string]string) (Calculator, error) {
	build, ok := builders[name]
	if !ok {
		return nil, &ParamError{Param: "name", Reason: fmt.Sprintf("unsupported indicator %q; supported: %s", name, strings.Join(Names(), ", "))}
	}
	p := &params{raw: raw, used: map[string]bool{}}
	p.choice("series_type", "close", "close")
	calc := build(p)
	if p.err != nil {
		return nil, p.err
	}
	for _, param := range sortedParams(raw) {
		if !p.used[param] {
			return nil, &ParamError{Param: param, Reason: fmt.Sprintf("%s has no such parameter; it takes: %s", name, strings.Join(sortedParams(p.used), ", "))}
		}
	}
	return calc, nil
}

const maxPeriod = 1000

type params struct {
	raw  map[string]string
	used map[string]bool
	err  *ParamError
}

func (p *params) fail(param, format string, args ...any) {
	if p.err == nil {
		p.err = &ParamError{Param: param, Reason: fmt.Sprintf(format, args...)}
	}
}

func (p *params) period(name string, fallback int) int {
	p.used[name] = true
	text, ok := p.raw[name]
	if !ok {
		return fallback
	}
	value, err := strconv.Atoi(text)
	if err != nil || value < 1 || value > maxPeriod {
		p.fail(name, "must be an integer from 1 to %d, got %s", maxPeriod, text)
		return fallback
	}
	return value
}

func (p *params) number(name string, fallback float64) float64 {
	p.used[name] = true
	text, ok := p.raw[name]
	if !ok {
		return fallback
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 {
		p.fail(name, "must be a positive number, got %s", text)
		return fallback
	}
	return value
}

// choice reads a parameter that must be one of allowed, ignoring case.
func (p *params) choice(name, fallback string, allowed ...string) string {
	p.used[name] = true
	text, ok := p.raw[name]
	if !ok {
		return fallback
	}
	for _, option := range allowed {
		if strings.EqualFold(text, option) {
			return option
		}
	}
	p.fail(name, "unsupported value %q; supported: %s", text, strings.Join(allowed, ", "))
	return fallback
}

func sortedParams[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// SMA is the simple moving average of the last N closes.
type SMA struct {
	N      int
	Window []float64
	Pos    int
	Sum    float64
}

// Update implements Calculator.
func (s *SMA) Update(c float64) {
	if len(s.Window) < s.N {
		s.Window = append(s.Window, c)
		s.Sum += c
		return
	}
	s.Sum += c - s.Window[s.Pos]
	s.Window[s.Pos] = c
	if s.Pos = (s.Pos + 1) % s.N; s.Pos == 0 {
		// Re-add once per lap so rounding error cannot accumulate.
		s.Sum = 0
		for _, v := range s.Window {
			s.Sum += v
		}
	}
}

// Value implements Calculator.
func (s *SMA) Value() (float64, bool) {
	if len(s.Window) < s.N {
		return 0, false
	}
	return s.Sum / float64(s.N), true
}

// EMA is the exponential moving average, seeded with the simple average of
// the first N closes.
type EMA struct {
	N     int
	Count int
	Sum   float64
	Val   float64
}

// Update implements Calculator.
func (e *EMA) Update(c float64) {
	e.Count++
	switch {
	case e.Count < e.N:
		e.Sum += c
	case e.Count == e.N:
		e.Val = (e.Sum + c) / float64(e.N)
	default:
		e.Val += (c - e.Val) * 2 / float64(e.N+1)
	}
}

// Value implements Calculator.
func (e *EMA) Value() (float64, bool) { return e.Val, e.Count >= e.N }

// RSI is Wilder's relative strength index over N changes.
type RSI struct {
	N     int
	Count int // closes seen
	Prev  float64
	Gain  float64
	Loss  float64
}

// Update implements Calculator.
func (r *RSI) Update(c float64) {
	if r.Count == 0 {
		r.Prev, r.Count = c, 1
		return
	}
	change := c - r.Prev
	r.Prev = c
	r.Count++
	gain, loss := math.Max(change, 0), math.Max(-change, 0)
	n := float64(r.N)
	switch changes := r.Count - 1; {
	case changes < r.N:
		r.Gain += gain
		r.Loss += loss
	case changes == r.N:
		r.Gain, r.Loss = (r.Gain+gain)/n, (r.Loss+loss)/n
	default:
		r.Gain, r.Loss = (r.Gain*(n-1)+gain)/n, (r.Loss*(n-1)+loss)/n
	}
}

// Value implements Calculator.
func (r *RSI) Value() (float64, bool) {
	if r.Count-1 < r.N {
		return 0, false
	}
	if r.Gain+r.Loss == 0 {
		return 0, true
	}
	return 100 * r.Gain / (r.Gain + r.Loss), true
}

// ROC is the percentage change against the close N candles ago.
type ROC struct {
	N      int
	Window []float64 // the last N+1 closes, oldest first
}

// Update implements Calculator.
func (r *ROC) Update(c float64) {
	r.Window = append(r.Window, c)
	if len(r.Window) > r.N+1 {
		r.Window = append(r.Window[:0], r.Window[1:]...)
	}
}

// Value implements Calculator.
func (r *ROC) Value() (float64, bool) {
	if len(r.Window) < r.N+1 || r.Window[0] == 0 {
		return 0, false
	}
	return (r.Window[len(r.Window)-1]/r.Window[0] - 1) * 100, true
}

// MACD is the difference of a fast and a slow EMA, with a signal EMA over
// it. Output picks the series a rule compares: macd, macd_signal or
// macd_hist.
type MACD struct {
	Fast, Slow, Signal EMA
	Output             string
}

// Update implements Calculator.
func (m *MACD) Update(c float64) {
	m.Fast.Update(c)
	m.Slow.Update(c)
	if _, ok := m.Slow.Value(); ok {
		m.Signal.Update(m.Fast.Val - m.Slow.Val)
	}
}

// Value implements Calculator.
func (m *MACD) Value() (float64, bool) {
	if _, ok := m.Slow.Value(); !ok {
		return 0, false
	}
	line := m.Fast.Val - m.Slow.Val
	if m.Output == "macd" {
		return line, true
	}
	signal, ok := m.Signal.Value()
	if !ok {
		return 0, false
	}
	if m.Output == "macd_signal" {
		return signal, true
	}
	return line - signal, true
}

// BBands is Bollinger Bands: a simple moving average and SD population
// standard deviations around it. Output picks upper_band, middle_band or
// lower_band.
type BBands struct {
	Mean   SMA
	SD     float64
	Output string
}

// Update implements Calculator.
func (b *BBands) Update(c float64) { b.Mean.Update(c) }

// Value implements Calculator.
func (b *BBands) Value() (float64, bool) {
	mean, ok := b.Mean.Value()
	if !ok {
		return 0, false
	}
	var squares float64
	for _, v := range b.Mean.Window {
		squares += (v - mean) * (v - mean)
	}
	deviation := b.SD * math.Sqrt(squares/float64(b.Mean.N))
	switch b.Output {
	case "upper_band":
		return mean + deviation, true
	case "lower_band":
		return mean - deviation, true
	}
	return mean, true
}
