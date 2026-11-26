package gobreaker

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func newTestGroup(st GroupSettings) *CircuitBreakerGroup[string, bool] {
	if st.ReadyToTrip == nil {
		st.ReadyToTrip = func(counts Counts) bool {
			return counts.ConsecutiveFailures > 2
		}
	}
	return NewCircuitBreakerGroup[string, bool](st)
}

func succeedGroup(g *CircuitBreakerGroup[string, bool], key string) error {
	_, err := g.Execute(key, func() (bool, error) { return true, nil })
	return err
}

func failGroup(g *CircuitBreakerGroup[string, bool], key string) error {
	_, err := g.Execute(key, func() (bool, error) { return false, errFailed })
	if errors.Is(err, errFailed) {
		return nil
	}
	return err
}

func TestGroupIsolation(t *testing.T) {
	g := newTestGroup(GroupSettings{Settings: Settings{Name: "backend"}})
	defer g.Close()

	// One group keeps failing until its breaker trips.
	for i := 0; i < 3; i++ {
		assert.Nil(t, failGroup(g, "failing"))
	}
	assert.Equal(t, StateOpen, g.State("failing"))

	// Requests to the failing group are rejected...
	_, err := g.Execute("failing", func() (bool, error) { return true, nil })
	assert.Equal(t, ErrOpenState, err)

	// ...but the healthy group is not affected.
	assert.Equal(t, StateClosed, g.State("healthy"))
	for i := 0; i < 10; i++ {
		assert.Nil(t, succeedGroup(g, "healthy"))
	}
	assert.Equal(t, StateClosed, g.State("healthy"))

	counts, ok := g.Counts("healthy")
	assert.True(t, ok)
	assert.Equal(t, uint32(10), counts.TotalSuccesses)
	assert.Equal(t, uint32(0), counts.TotalFailures)
}

func TestGroupSharedStateWithinGroup(t *testing.T) {
	g := newTestGroup(GroupSettings{})
	defer g.Close()

	// Failures of the same key accumulate across calls.
	assert.Nil(t, failGroup(g, "key"))
	assert.Nil(t, failGroup(g, "key"))
	assert.Equal(t, StateClosed, g.State("key"))
	assert.Nil(t, failGroup(g, "key"))
	assert.Equal(t, StateOpen, g.State("key"))

	// An unknown key is a fresh, closed group.
	assert.Equal(t, StateClosed, g.State("other"))
	_, ok := g.Counts("other")
	assert.False(t, ok)
}

func TestGroupStateChangeName(t *testing.T) {
	stateChange := make(chan StateChange, 16)
	st := GroupSettings{
		Settings: Settings{
			Name: "backend",
			OnStateChange: func(name string, from State, to State) {
				stateChange <- StateChange{name: name, from: from, to: to}
			},
		},
	}
	g := newTestGroup(st)
	defer g.Close()

	for i := 0; i < 3; i++ {
		assert.Nil(t, failGroup(g, "a"))
	}

	select {
	case sc := <-stateChange:
		assert.Equal(t, "backend/a", sc.name)
		assert.Equal(t, StateClosed, sc.from)
		assert.Equal(t, StateOpen, sc.to)
	case <-time.After(time.Second):
		t.Fatal("expected a state change notification")
	}
}

func TestGroupMaxGroups(t *testing.T) {
	g := newTestGroup(GroupSettings{MaxGroups: 2})
	defer g.Close()

	assert.Nil(t, succeedGroup(g, "a"))
	time.Sleep(time.Millisecond)
	assert.Nil(t, succeedGroup(g, "b"))
	time.Sleep(time.Millisecond)

	// Creating a third group at the limit evicts the least recently used one.
	assert.Nil(t, succeedGroup(g, "c"))
	assert.Equal(t, 2, g.GroupCount())
	_, ok := g.Counts("a")
	assert.False(t, ok)
	_, ok = g.Counts("b")
	assert.True(t, ok)
	_, ok = g.Counts("c")
	assert.True(t, ok)

	// The limit keeps holding under churn.
	for i := 0; i < 10; i++ {
		assert.Nil(t, succeedGroup(g, fmt.Sprintf("key-%d", i)))
		assert.LessOrEqual(t, g.GroupCount(), 2)
	}
}

func TestGroupIdleEviction(t *testing.T) {
	g := newTestGroup(GroupSettings{
		IdleTimeout:     50 * time.Millisecond,
		CleanupInterval: 10 * time.Millisecond,
	})
	defer g.Close()

	assert.Nil(t, succeedGroup(g, "idle"))
	assert.Equal(t, 1, g.GroupCount())

	assert.Eventually(t, func() bool {
		return g.GroupCount() == 0
	}, 2*time.Second, 10*time.Millisecond)

	// An evicted group restarts with fresh counters on next use.
	assert.Nil(t, succeedGroup(g, "idle"))
	counts, ok := g.Counts("idle")
	assert.True(t, ok)
	assert.Equal(t, uint32(1), counts.Requests)
}

func TestGroupRemove(t *testing.T) {
	g := newTestGroup(GroupSettings{})
	defer g.Close()

	assert.Nil(t, failGroup(g, "key"))
	g.Remove("key")
	_, ok := g.Counts("key")
	assert.False(t, ok)
	g.Remove("key") // removing a missing group is a no-op
}

func TestGroupClose(t *testing.T) {
	g := newTestGroup(GroupSettings{})
	g.Close()
	g.Close() // Close is idempotent

	// Groups remain usable after Close.
	assert.Nil(t, succeedGroup(g, "key"))
	assert.Equal(t, StateClosed, g.State("key"))
}

func TestGroupConcurrent(t *testing.T) {
	g := newTestGroup(GroupSettings{MaxGroups: 8})
	defer g.Close()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("key-%d", i%4)
			for j := 0; j < 100; j++ {
				if i%2 == 0 {
					_ = succeedGroup(g, key)
				} else {
					_ = failGroup(g, key)
				}
				_ = g.State(key)
			}
		}(i)
	}
	wg.Wait()

	assert.LessOrEqual(t, g.GroupCount(), 8)
}

func BenchmarkGroupExecute(b *testing.B) {
	g := newTestGroup(GroupSettings{})
	defer g.Close()

	req := func() (bool, error) { return true, nil }
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = g.Execute("key", req)
	}
}

func BenchmarkGroupExecuteParallel(b *testing.B) {
	g := newTestGroup(GroupSettings{})
	defer g.Close()

	req := func() (bool, error) { return true, nil }
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = g.Execute("key", req)
		}
	})
}
