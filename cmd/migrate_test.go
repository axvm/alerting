package cmd

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetryKeepsTryingUntilTheCallSucceeds(t *testing.T) {
	calls, reported := 0, 0
	err := retry(context.Background(), time.Minute, time.Millisecond, func(int, error) { reported++ }, func() error {
		if calls++; calls < 4 {
			return errors.New("postgres is not up yet")
		}
		return nil
	})
	if err != nil || calls != 4 || reported != 3 {
		t.Fatalf("err %v after %d calls and %d reports; want success on the 4th call, 3 reports", err, calls, reported)
	}
}

func TestRetryGivesUpWithTheLastErrorWhenTheTimeIsUp(t *testing.T) {
	calls := 0
	want := errors.New("still down")
	err := retry(context.Background(), 20*time.Millisecond, 5*time.Millisecond, func(int, error) {}, func() error {
		calls++
		return want
	})
	if !errors.Is(err, want) || calls < 2 {
		t.Fatalf("err %v after %d calls; want the last error after several attempts", err, calls)
	}
}

func TestRetryStopsAtOnceWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	want := errors.New("down")
	err := retry(ctx, time.Hour, time.Hour, func(int, error) {}, func() error {
		calls++
		cancel()
		return want
	})
	if !errors.Is(err, want) || calls != 1 {
		t.Fatalf("err %v after %d calls; want one call and its error", err, calls)
	}
}
