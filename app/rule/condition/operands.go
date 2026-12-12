package condition

import (
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"alertengine/app/indicator"
	"alertengine/app/market"
)

// PriceKey is the snapshot key of the price operand.
const PriceKey = "price"

// DailyInterval is the interval of daily rules; the others are stream
// intervals.
const DailyInterval = "1day"

// Intervals lists the candle intervals a rule may use.
var Intervals = []string{"1min", "5min", "1h", DailyInterval}

// Operand is one side of a comparison.
type Operand interface {
	// Key identifies the operand's value in a Snapshot. Two operands with
	// the same key are the same series, so it is computed once per symbol.
	Key() string
	// Value reads the operand at s; false means not available yet.
	Value(s Snapshot) (float64, bool)
}

// operandParsers is the registry: add an operand kind here and it is accepted
// by validation. Its values are supplied by whoever fills the Snapshot.
var operandParsers = map[string]func(raw json.RawMessage, path string) (Operand, error){
	"value":     parseConstant,
	"price":     parsePrice,
	"indicator": parseIndicator,
	"field":     parseField,
}

func parseOperand(raw json.RawMessage, path string) (Operand, error) {
	fields, err := object(raw, path)
	if err != nil {
		return nil, err
	}
	supported := strings.Join(sortedKeys(operandParsers), ", ")
	if len(fields) != 1 {
		return nil, invalid(path, "must have exactly one key naming the operand; supported: %s", supported)
	}
	for kind, body := range fields {
		parse, ok := operandParsers[kind]
		if !ok {
			return nil, invalid(path, "unknown operand %q; supported: %s", kind, supported)
		}
		return parse(body, path+"."+kind)
	}
	panic("unreachable")
}

// Constant is {"value": 1.085}.
type Constant float64

// Key is the same for every constant: a constant never reads the snapshot.
func (c Constant) Key() string { return "value" }

// Value returns the constant.
func (c Constant) Value(Snapshot) (float64, bool) { return float64(c), true }

func parseConstant(raw json.RawMessage, path string) (Operand, error) {
	var number *float64
	if err := json.Unmarshal(raw, &number); err != nil || number == nil {
		return nil, invalid(path, "must be a number")
	}
	return Constant(*number), nil
}

// Price is {"price": {}}: the latest tick on the stream, the latest daily
// close in daily rules.
type Price struct{}

// Key returns PriceKey.
func (Price) Key() string { return PriceKey }

// Value reads the price from s.
func (Price) Value(s Snapshot) (float64, bool) { return s.Lookup(PriceKey) }

func parsePrice(raw json.RawMessage, path string) (Operand, error) {
	fields, err := object(raw, path)
	if err != nil {
		return nil, err
	}
	if len(fields) != 0 {
		return nil, invalid(path, "takes no parameters; write {}")
	}
	return Price{}, nil
}

// Indicator is {"indicator": {"name": "rsi", "interval": "5min", ...}} with
// the indicator's own parameters alongside.
type Indicator struct {
	Name     string
	Interval string
	// Params holds the remaining parameters as written, for example
	// {"time_period": "14"}.
	Params map[string]string
	key    string
}

// Key is the indicator's name, interval and parameters in a fixed order,
// for example "rsi:5min:time_period=14".
func (i Indicator) Key() string { return i.key }

// Value reads the indicator from s.
func (i Indicator) Value(s Snapshot) (float64, bool) { return s.Lookup(i.key) }

func parseIndicator(raw json.RawMessage, path string) (Operand, error) {
	fields, err := object(raw, path)
	if err != nil {
		return nil, err
	}

	ind := Indicator{Params: make(map[string]string)}
	if err := requiredString(fields, "name", path, &ind.Name); err != nil {
		return nil, err
	}
	if err := requiredString(fields, "interval", path, &ind.Interval); err != nil {
		return nil, err
	}
	if !slices.Contains(Intervals, ind.Interval) {
		return nil, invalid(path+".interval", "unsupported interval %q; supported: %s", ind.Interval, strings.Join(Intervals, ", "))
	}

	key := []string{ind.Name, ind.Interval}
	for _, name := range sortedKeys(fields) {
		if name == "name" || name == "interval" {
			continue
		}
		value, ok := scalar(fields[name])
		if !ok {
			return nil, invalid(path+"."+name, "must be a number or a string")
		}
		ind.Params[name] = value
		key = append(key, name+"="+value)
	}
	ind.key = strings.Join(key, ":")

	// Building the calculator checks the name and every parameter.
	if _, err := indicator.New(ind.Name, ind.Params); err != nil {
		var bad *indicator.ParamError
		if errors.As(err, &bad) {
			return nil, invalid(path+"."+bad.Param, "%s", bad.Reason)
		}
		return nil, invalid(path, "%v", err)
	}
	return ind, nil
}

// Field is {"field": "statistics.valuations_metrics.trailing_pe"}: a value
// from a fundamentals endpoint, named by the endpoint and the path in its
// response. A number in the path is an array index.
type Field struct {
	Endpoint string
	Path     []string
	key      string
}

// Key is the field as written in the rule.
func (f Field) Key() string { return f.key }

// Value reads the field from s.
func (f Field) Value(s Snapshot) (float64, bool) { return s.Lookup(f.key) }

// Resolve follows the path through the endpoint's decoded response. It
// reports false when the path does not lead to a number.
//
// A response wraps its data in a key named after the endpoint, next to
// "meta". The path may start at the top of the response, as in
// earnings.earnings.0.surprise_prc, or inside that key, as in
// statistics.valuations_metrics.trailing_pe: both are tried.
func (f Field) Resolve(response any) (float64, bool) {
	if value, ok := follow(response, f.Path); ok {
		return value, true
	}
	if top, ok := response.(map[string]any); ok {
		return follow(top[f.Endpoint], f.Path)
	}
	return 0, false
}

func follow(at any, path []string) (float64, bool) {
	for _, step := range path {
		switch node := at.(type) {
		case map[string]any:
			next, ok := node[step]
			if !ok {
				return 0, false
			}
			at = next
		case []any:
			index, err := strconv.Atoi(step)
			if err != nil || index < 0 || index >= len(node) {
				return 0, false
			}
			at = node[index]
		default:
			return 0, false
		}
	}
	switch value := at.(type) {
	case float64:
		return value, true
	case json.Number:
		number, err := value.Float64()
		return number, err == nil
	case string:
		// Some endpoints send numbers as text.
		number, err := strconv.ParseFloat(value, 64)
		return number, err == nil
	}
	return 0, false
}

func parseField(raw json.RawMessage, path string) (Operand, error) {
	var text string
	if err := json.Unmarshal(raw, &text); err != nil || text == "" {
		return nil, invalid(path, "must be a string: an endpoint and a path in its response, such as statistics.valuations_metrics.trailing_pe")
	}
	parts := strings.Split(text, ".")
	endpoints := strings.Join(market.FundamentalEndpoints(), ", ")
	if !market.IsFundamental(parts[0]) {
		return nil, invalid(path, "unknown endpoint %q; supported: %s", parts[0], endpoints)
	}
	if len(parts) < 2 {
		return nil, invalid(path, "needs a path inside the %s response, such as %s.<key>", parts[0], parts[0])
	}
	if slices.Contains(parts, "") {
		return nil, invalid(path, "has an empty path segment in %q", text)
	}
	return Field{Endpoint: parts[0], Path: parts[1:], key: text}, nil
}

func requiredString(fields map[string]json.RawMessage, name, path string, into *string) error {
	raw, ok := fields[name]
	if !ok {
		return invalid(path+"."+name, "required")
	}
	if err := json.Unmarshal(raw, into); err != nil || *into == "" {
		return invalid(path+"."+name, "must be a non-empty string")
	}
	return nil
}

// scalar returns a JSON number or string as text.
func scalar(raw json.RawMessage) (string, bool) {
	var number json.Number
	if err := json.Unmarshal(raw, &number); err == nil && len(raw) > 0 && raw[0] != '"' && number != "" {
		return number.String(), true
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil && len(raw) > 0 && raw[0] == '"' {
		return text, true
	}
	return "", false
}
