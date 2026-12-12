// Package condition parses a rule's condition into a tree and evaluates it.
//
// A condition is {"all": [...]}, {"any": [...]} or a comparison
// {"left": operand, "op": operator, "right": operand}, nested to any depth.
// Operands are registered in operands.go and operators in operators.go; a new
// one is added there and nowhere else.
package condition

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

const (
	maxDepth = 32
	maxNodes = 512
)

// Snapshot gives the value of every non-constant operand of one symbol at one
// moment. Lookup reports false when a value is not available yet.
type Snapshot interface {
	Lookup(key string) (float64, bool)
}

// Error is a validation failure. Path points into the rule's JSON, for
// example "condition.all[1].left.indicator.interval".
type Error struct {
	Path   string
	Reason string
}

func (e *Error) Error() string { return e.Path + ": " + e.Reason }

func invalid(path, format string, args ...any) *Error {
	return &Error{Path: path, Reason: fmt.Sprintf(format, args...)}
}

// Condition is a parsed, validated condition.
type Condition struct {
	root     node
	operands []Operand
	daily    bool
	news     bool
}

// Parse validates raw and builds its tree. A failure is always an *Error.
func Parse(raw json.RawMessage) (*Condition, error) {
	p := &parser{}
	root, err := p.node(raw, "condition", 0)
	if err != nil {
		return nil, err
	}

	c := &Condition{root: root}
	seen := make(map[string]bool)
	daily, intraday, fields := false, false, false
	root.visit(func(o Operand) {
		if _, constant := o.(Constant); constant {
			return
		}
		if !seen[o.Key()] {
			seen[o.Key()] = true
			c.operands = append(c.operands, o)
		}
		switch operand := o.(type) {
		case Indicator:
			if operand.Interval == DailyInterval {
				daily = true
			} else {
				intraday = true
			}
		case Field:
			fields = true
		}
	})
	if daily && intraday {
		return nil, invalid("condition", "mixes %s indicators with intraday ones; a rule must use one or the other", DailyInterval)
	}
	if fields && intraday {
		return nil, invalid("condition", "mixes a field with intraday indicators; fundamentals belong to daily rules, so use interval %s", DailyInterval)
	}
	// Fundamentals change at most daily, so a rule reading one is daily. A
	// news rule is not driven by ticks either.
	_, c.news = root.(news)
	daily = daily || fields || c.news
	c.daily = daily
	return c, nil
}

// Daily reports whether the condition reads daily candles or fundamentals. Such a rule is
// evaluated when a daily candle closes; every other rule is evaluated on
// each tick of the stream.
func (c *Condition) Daily() bool {
	return c.daily
}

// News reports whether this is a news rule: it fires once per fresh news
// item about its symbol instead of on a condition turning true.
func (c *Condition) News() bool {
	return c.news
}

// Eval reports whether the condition holds at cur. prev is the snapshot of
// the previous tick or candle; crossing operators compare the two.
func (c *Condition) Eval(prev, cur Snapshot) bool {
	return c.root.eval(prev, cur)
}

// Operands returns the distinct non-constant operands the condition reads.
func (c *Condition) Operands() []Operand {
	return c.operands
}

// Values returns the operand values available at s, keyed by operand key.
func (c *Condition) Values(s Snapshot) map[string]float64 {
	values := make(map[string]float64, len(c.operands))
	for _, o := range c.operands {
		if v, ok := o.Value(s); ok {
			values[o.Key()] = v
		}
	}
	return values
}

// news is {"news": {}}: the rule fires once for every fresh news item about
// the symbol. Items are events, not a state that turns true and false, so
// the node is never true and the daily worker fires such a rule itself.
type news struct{}

func (news) eval(_, _ Snapshot) bool { return false }
func (news) visit(func(Operand))     {}

type node interface {
	eval(prev, cur Snapshot) bool
	visit(func(Operand))
}

type group struct {
	all      bool
	children []node
}

func (g group) eval(prev, cur Snapshot) bool {
	for _, child := range g.children {
		if child.eval(prev, cur) != g.all {
			return !g.all
		}
	}
	return g.all
}

func (g group) visit(fn func(Operand)) {
	for _, child := range g.children {
		child.visit(fn)
	}
}

type comparison struct {
	left, right Operand
	op          operator
}

func (c comparison) eval(prev, cur Snapshot) bool {
	curLeft, ok := c.left.Value(cur)
	if !ok {
		return false
	}
	curRight, ok := c.right.Value(cur)
	if !ok {
		return false
	}
	var prevLeft, prevRight float64
	if c.op.needsPrev {
		if prevLeft, ok = c.left.Value(prev); !ok {
			return false
		}
		if prevRight, ok = c.right.Value(prev); !ok {
			return false
		}
	}
	return c.op.test(prevLeft, prevRight, curLeft, curRight)
}

func (c comparison) visit(fn func(Operand)) {
	fn(c.left)
	fn(c.right)
}

type parser struct {
	nodes int
}

func (p *parser) node(raw json.RawMessage, path string, depth int) (node, error) {
	if depth > maxDepth {
		return nil, invalid(path, "nested deeper than %d levels", maxDepth)
	}
	if p.nodes++; p.nodes > maxNodes {
		return nil, invalid(path, "more than %d conditions in one rule", maxNodes)
	}
	fields, err := object(raw, path)
	if err != nil {
		return nil, err
	}

	if body, ok := fields["news"]; ok {
		options, err := object(body, path+".news")
		switch {
		case depth > 0:
			return nil, invalid(path, "news must be the whole condition; it cannot be combined with others")
		case len(fields) != 1:
			return nil, invalid(path, "%q must be the only key of its object", "news")
		case err != nil:
			return nil, err
		case len(options) != 0:
			return nil, invalid(path+".news", "takes no parameters; write {}")
		}
		return news{}, nil
	}

	for _, kind := range []string{"all", "any"} {
		items, ok := fields[kind]
		if !ok {
			continue
		}
		if len(fields) != 1 {
			return nil, invalid(path, "%q must be the only key of its object", kind)
		}
		var list []json.RawMessage
		if err := json.Unmarshal(items, &list); err != nil || len(list) == 0 {
			return nil, invalid(path+"."+kind, "must be a non-empty array of conditions")
		}
		g := group{all: kind == "all", children: make([]node, 0, len(list))}
		for i, item := range list {
			child, err := p.node(item, fmt.Sprintf("%s.%s[%d]", path, kind, i), depth+1)
			if err != nil {
				return nil, err
			}
			g.children = append(g.children, child)
		}
		return g, nil
	}

	for _, key := range sortedKeys(fields) {
		if key != "left" && key != "op" && key != "right" {
			return nil, invalid(path+"."+key, `unknown key; a condition is {"all": [...]}, {"any": [...]} or {"left": ..., "op": ..., "right": ...}`)
		}
	}
	for _, key := range []string{"left", "op", "right"} {
		if _, ok := fields[key]; !ok {
			return nil, invalid(path+"."+key, "required")
		}
	}

	var name string
	if err := json.Unmarshal(fields["op"], &name); err != nil {
		return nil, invalid(path+".op", "must be a string; supported: %s", strings.Join(sortedKeys(operators), ", "))
	}
	op, ok := operators[name]
	if !ok {
		return nil, invalid(path+".op", "unknown operator %q; supported: %s", name, strings.Join(sortedKeys(operators), ", "))
	}
	left, err := parseOperand(fields["left"], path+".left")
	if err != nil {
		return nil, err
	}
	right, err := parseOperand(fields["right"], path+".right")
	if err != nil {
		return nil, err
	}
	return comparison{left: left, right: right, op: op}, nil
}

func object(raw json.RawMessage, path string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, invalid(path, "must be a JSON object")
	}
	return fields, nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
