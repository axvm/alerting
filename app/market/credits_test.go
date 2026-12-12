package market

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"alertengine/app/platform/postgres/pgtest"
)

// creditMeter returns a credit meter whose "next minute" never comes within the
// test: a caller out of credits waits until its context ends.
func creditMeter(t *testing.T, limit, reserve int) *Credits {
	t.Helper()
	c := NewCredits(pgtest.Open(t), limit, reserve)
	c.untilNextMinute = func() time.Duration { return time.Hour }
	return c
}

func refused(c *Credits, priority Priority, credits int) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	return errors.Is(c.Acquire(ctx, priority, credits), context.DeadlineExceeded)
}

func TestBackgroundCallsLeaveTheReserveForInteractiveOnes(t *testing.T) {
	c := creditMeter(t, 10, 4)
	ctx := context.Background()
	for i := range 6 {
		if err := c.Acquire(ctx, Background, 1); err != nil {
			t.Fatalf("background call %d of 6: %v", i+1, err)
		}
	}
	if !refused(c, Background, 1) {
		t.Fatal("a 7th background call took a credit from the reserve of 4 out of 10")
	}
	for i := range 4 {
		if err := c.Acquire(ctx, Interactive, 1); err != nil {
			t.Fatalf("interactive call %d of 4 in the reserve: %v", i+1, err)
		}
	}
	if !refused(c, Interactive, 1) {
		t.Fatal("an 11th call passed a limit of 10 a minute")
	}
}

func TestProcessesSharingTheMeterNeverExceedTheLimitTogether(t *testing.T) {
	pool := pgtest.Open(t)
	var granted atomic.Int32
	var wg sync.WaitGroup
	for range 40 {
		wg.Go(func() {
			// Each caller has its own meter, as each process does.
			c := NewCredits(pool, 25, 0)
			c.untilNextMinute = func() time.Duration { return time.Hour }
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if c.Acquire(ctx, Interactive, 1) == nil {
				granted.Add(1)
			}
		})
	}
	wg.Wait()
	if n := granted.Load(); n != 25 {
		t.Fatalf("%d of 40 concurrent callers got a credit, want exactly the limit of 25", n)
	}
}

func TestAfterTheAPIRefusesACallTheMinuteIsSpentForEveryone(t *testing.T) {
	c := creditMeter(t, 10, 0)
	ctx := context.Background()
	if err := c.Acquire(ctx, Interactive, 1); err != nil {
		t.Fatal(err)
	}
	if err := c.Exhausted(ctx); err != nil {
		t.Fatal(err)
	}
	if !refused(c, Interactive, 1) {
		t.Fatal("a call passed in a minute the API had declared spent")
	}
}

func TestACallDearerThanTheBackgroundShareStillGoesThrough(t *testing.T) {
	c := creditMeter(t, 10, 8)
	// Background may spend 2, the call costs 5: it must not wait for ever.
	if err := c.Acquire(context.Background(), Background, 5); err != nil {
		t.Fatal(err)
	}
}
