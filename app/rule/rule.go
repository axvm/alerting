// Package rule holds the rule domain: what a trader asks to be alerted about.
package rule

import "encoding/json"

// Rule is a stored rule. Condition is the validated condition as JSON.
type Rule struct {
	ID        string
	UserID    string
	Name      string
	Symbols   []string
	Condition json.RawMessage
	// Stream is true for a rule evaluated on every tick, false for a daily
	// rule.
	Stream bool
}
