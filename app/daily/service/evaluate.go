package service

import (
	"time"

	"alertengine/app/rule/condition"
)

// Step is a change of a daily rule's state on a candle.
type Step struct {
	Day    time.Time
	Seq    int64
	Active bool
	// Values are the operand values that fired the rule; nil on a re-arm.
	Values map[string]float64
}

// DayNumber orders daily candles: the days since the UNIX epoch.
func DayNumber(day time.Time) int64 {
	return day.Unix() / 86400
}

// Evaluate continues a daily rule over the candles it has not seen: those
// after the day numbered seq. active is the state it was left in. A rule
// never evaluated before (seq below zero) starts at the newest candle, as a
// stream rule starts at the first tick after it is created.
//
// It returns the state changes in order and the day number evaluated up to,
// which is seq when there was nothing new.
func Evaluate(cond *condition.Condition, days []Day, active bool, seq int64) (steps []Step, upTo int64) {
	at := func(i int) Values {
		if i < 0 {
			return Values{}
		}
		return days[i].Values
	}
	upTo = seq
	for i := range days {
		number := DayNumber(days[i].Date)
		if number <= seq || (seq < 0 && i < len(days)-1) {
			continue
		}
		upTo = number
		now := cond.Eval(at(i-1), at(i))
		if now == active {
			continue
		}
		active = now
		step := Step{Day: days[i].Date, Seq: number, Active: now}
		if now {
			step.Values = cond.Values(at(i))
		}
		steps = append(steps, step)
	}
	return steps, upTo
}
