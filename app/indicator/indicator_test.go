package indicator

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"strings"
	"testing"
)

func build(t *testing.T, name string, params map[string]string) Calculator {
	t.Helper()
	calc, err := New(name, params)
	if err != nil {
		t.Fatalf("New(%s, %v): %v", name, params, err)
	}
	return calc
}

func feed(calc Calculator, closes ...float64) {
	for _, c := range closes {
		calc.Update(c)
	}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestHandComputedValues(t *testing.T) {
	closes := []float64{10, 11, 12, 11, 13, 14, 13, 15}
	cases := []struct {
		name   string
		params map[string]string
		want   float64
	}{
		// mean of the last three closes
		{"sma", map[string]string{"time_period": "3"}, 14},
		// seed mean(10,11,12)=11, then k=0.5: 11, 12, 13, 13, 14
		{"ema", map[string]string{"time_period": "3"}, 14},
		// 15 against 13 three candles ago
		{"roc", map[string]string{"time_period": "3"}, (15.0/13 - 1) * 100},
		// middle band is the mean of the last four closes
		{"bbands", map[string]string{"time_period": "4"}, 13.75},
		// population deviation of 13,14,13,15 is sqrt(0.6875)
		{"bbands", map[string]string{"time_period": "4", "sd": "2", "output": "upper_band"}, 13.75 + 2*math.Sqrt(0.6875)},
		{"bbands", map[string]string{"time_period": "4", "output": "lower_band"}, 13.75 - 2*math.Sqrt(0.6875)},
	}
	for _, tc := range cases {
		calc := build(t, tc.name, tc.params)
		feed(calc, closes...)
		got, ok := calc.Value()
		if !ok || !near(got, tc.want) {
			t.Errorf("%s %v = %v (ok %v), want %v", tc.name, tc.params, got, ok, tc.want)
		}
	}
}

func TestRSIWilder(t *testing.T) {
	calc := build(t, "rsi", map[string]string{"time_period": "3"})
	feed(calc, 10, 11, 12)
	if _, ok := calc.Value(); ok {
		t.Fatal("RSI(3) must need three changes, got a value after two")
	}
	// changes +1 +1 -1: average gain 2/3, average loss 1/3
	feed(calc, 11)
	if got, ok := calc.Value(); !ok || !near(got, 100*(2.0/3)/(2.0/3+1.0/3)) {
		t.Fatalf("after the seed: %v %v", got, ok)
	}
	// +2: gain (2/3*2+2)/3 = 10/9, loss (1/3*2)/3 = 2/9
	feed(calc, 13)
	if got, _ := calc.Value(); !near(got, 100*(10.0/9)/(10.0/9+2.0/9)) {
		t.Fatalf("after one smoothed step: %v", got)
	}
}

func TestMACDOutputs(t *testing.T) {
	params := map[string]string{"fast_period": "2", "slow_period": "3", "signal_period": "2"}
	line := build(t, "macd", params)
	feed(line, 10, 11)
	if _, ok := line.Value(); ok {
		t.Fatal("MACD must wait for the slow EMA")
	}
	// fast: seed 10.5, then 11.5, 11.166667, 12.388889; slow: seed 11, 11, 12
	feed(line, 12, 11, 13)
	fastBefore := 11.5 + (11-11.5)*2/3
	fast := fastBefore + (13-fastBefore)*2/3
	if got, _ := line.Value(); !near(got, fast-12) {
		t.Fatalf("macd line = %v, want %v", got, fast-12)
	}

	hist := build(t, "macd", map[string]string{"fast_period": "2", "slow_period": "3", "signal_period": "2", "output": "macd_hist"})
	signal := build(t, "macd", map[string]string{"fast_period": "2", "slow_period": "3", "signal_period": "2", "output": "macd_signal"})
	feed(hist, 10, 11, 12, 11, 13)
	feed(signal, 10, 11, 12, 11, 13)
	l, _ := line.Value()
	s, okS := signal.Value()
	h, okH := hist.Value()
	if !okS || !okH || !near(h, l-s) {
		t.Fatalf("hist %v (ok %v) must be line %v minus signal %v (ok %v)", h, okH, l, s, okS)
	}
}

func TestNotReadyBeforeEnoughCandles(t *testing.T) {
	for _, name := range Names() {
		calc := build(t, name, nil)
		calc.Update(1)
		if _, ok := calc.Value(); ok {
			t.Errorf("%s reports a value after one candle", name)
		}
	}
}

func TestStateSurvivesJSON(t *testing.T) {
	closes := []float64{10, 11, 12, 11, 13, 14, 13, 15, 16, 14, 15, 17, 16, 18, 19, 17, 18, 20, 21, 19,
		20, 22, 21, 23, 24, 22, 23, 25, 26, 24, 25, 27, 26, 28, 29, 27, 28, 30, 31, 29}
	for _, name := range Names() {
		straight, restored := build(t, name, nil), build(t, name, nil)
		half := len(closes) / 2
		feed(straight, closes...)
		feed(restored, closes[:half]...)

		state, err := json.Marshal(restored)
		if err != nil {
			t.Fatal(err)
		}
		restored = build(t, name, nil)
		if err := json.Unmarshal(state, restored); err != nil {
			t.Fatal(err)
		}
		feed(restored, closes[half:]...)

		want, okWant := straight.Value()
		got, okGot := restored.Value()
		if okWant != okGot || !near(want, got) {
			t.Errorf("%s: restored %v (ok %v), straight %v (ok %v)", name, got, okGot, want, okWant)
		}
	}
}

func TestNewRejects(t *testing.T) {
	cases := []struct {
		name   string
		params map[string]string
		param  string
		reason string
	}{
		{"adx", nil, "name", `unsupported indicator "adx"; supported: bbands, ema, macd, roc, rsi, sma`},
		{"rsi", map[string]string{"time_period": "0"}, "time_period", "must be an integer from 1 to"},
		{"rsi", map[string]string{"time_period": "14.5"}, "time_period", "must be an integer"},
		{"rsi", map[string]string{"window": "14"}, "window", "rsi has no such parameter; it takes: series_type, time_period"},
		{"sma", map[string]string{"series_type": "open"}, "series_type", `unsupported value "open"; supported: close`},
		{"macd", map[string]string{"output": "line"}, "output", "supported: macd, macd_signal, macd_hist"},
		{"bbands", map[string]string{"ma_type": "EMA"}, "ma_type", "supported: SMA"},
		{"bbands", map[string]string{"sd": "-1"}, "sd", "must be a positive number"},
	}
	for _, tc := range cases {
		_, err := New(tc.name, tc.params)
		var invalid *ParamError
		if !errors.As(err, &invalid) || invalid.Param != tc.param || !strings.Contains(invalid.Reason, tc.reason) {
			t.Errorf("New(%s, %v) = %v, want %s: ...%s...", tc.name, tc.params, err, tc.param, tc.reason)
		}
	}
}

// The public eval data carries Twelve Data's own sma_20 next to each close.
func TestSMAMatchesTwelveData(t *testing.T) {
	raw, err := os.ReadFile("../../evals/public_candles.json")
	if err != nil {
		t.Skip("public candles not available:", err)
	}
	var data struct {
		Candles map[string][]struct {
			Close float64 `json:"close"`
			SMA20 float64 `json:"sma_20"`
		} `json:"candles"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		t.Fatal(err)
	}
	checked := 0
	for symbol, candles := range data.Candles {
		calc := build(t, "sma", map[string]string{"time_period": "20"})
		for i, candle := range candles {
			calc.Update(candle.Close)
			got, ok := calc.Value()
			if !ok {
				continue
			}
			if math.Abs(got-candle.SMA20)/candle.SMA20 > 1e-5 {
				t.Errorf("%s candle %d: sma %v, Twelve Data %v", symbol, i, got, candle.SMA20)
			}
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("no candle was compared")
	}
}
