package event

import (
	"encoding/json"
	"testing"
	"time"
)

func TestRuleChangesAreCopiedToTheRulesTopicAndTicksAreNot(t *testing.T) {
	p := NewPublisher(nil).MirrorRuleChanges("rule-changes")
	records, err := p.records([]Envelope{
		{Type: TypeRuleAdded, Rule: &Rule{RuleID: "r1", UserID: "u1", Symbol: "BTC/USD", Condition: json.RawMessage(`{}`)}},
		{Type: TypeTicks, Ticks: []Tick{{Symbol: "BTC/USD", Price: 1, Timestamp: time.Unix(1, 0)}}},
		{Type: TypeRuleRemoved, Rule: &Rule{RuleID: "r1", Symbol: "BTC/USD"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Topic "" is the producer's default one: the events feed.
	want := []string{"", "rule-changes", "", "", "rule-changes"}
	if len(records) != len(want) {
		t.Fatalf("%d records, want %d", len(records), len(want))
	}
	for i, r := range records {
		if r.Topic != want[i] {
			t.Errorf("record %d goes to %q, want %q", i, r.Topic, want[i])
		}
		if string(r.Key) != "BTC/USD" {
			t.Errorf("record %d has key %q: a symbol's records must share its key in both topics", i, r.Key)
		}
	}
	for _, pair := range [][2]int{{0, 1}, {3, 4}} {
		if string(records[pair[0]].Value) != string(records[pair[1]].Value) {
			t.Errorf("the copy in the rules topic differs from the event: %s vs %s", records[pair[1]].Value, records[pair[0]].Value)
		}
		e, err := Decode(records[pair[1]].Value)
		if err != nil || e.Rule == nil || e.Rule.RuleID != "r1" {
			t.Errorf("the copy does not decode as a rule change: %+v, %v", e, err)
		}
	}
}

func TestWithoutARulesTopicNothingIsCopied(t *testing.T) {
	records, err := NewPublisher(nil).records([]Envelope{{Type: TypeRuleAdded, Rule: &Rule{RuleID: "r1", Symbol: "EVAL:A", Condition: json.RawMessage(`{}`)}}})
	if err != nil || len(records) != 1 || records[0].Topic != "" || string(records[0].Key) != EvalPrefix {
		t.Fatalf("records = %+v, err %v", records, err)
	}
}
