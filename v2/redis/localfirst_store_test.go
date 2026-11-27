package redis

import (
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
	"github.com/stretchr/testify/require"
)

func newTestStore(t *testing.T) (*LocalFirstStore, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	return NewLocalFirstStore(client), mr
}

func TestLocalFirstStoreGetMissingReturnsZeroVersion(t *testing.T) {
	store, _ := newTestStore(t)

	record, err := store.GetState("cb")
	require.NoError(t, err)
	require.Equal(t, uint64(0), record.Version)
}

func TestLocalFirstStoreCasSucceedsThenConflicts(t *testing.T) {
	store, _ := newTestStore(t)

	first := gobreaker.StateRecord{
		Version:    1,
		State:      gobreaker.StateOpen,
		InstanceID: "a",
		UpdatedAt:  time.Now(),
	}
	current, ok, err := store.CompareAndSwapState("cb", 0, first)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(1), current.Version)

	// A stale expected version must be rejected and return the winner.
	stale := gobreaker.StateRecord{Version: 1, State: gobreaker.StateClosed, InstanceID: "b"}
	current, ok, err = store.CompareAndSwapState("cb", 0, stale)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, gobreaker.StateOpen, current.State)
	require.Equal(t, "a", current.InstanceID)

	// The next writer using the actual current version succeeds.
	next := gobreaker.StateRecord{Version: 2, State: gobreaker.StateHalfOpen, InstanceID: "b"}
	current, ok, err = store.CompareAndSwapState("cb", 1, next)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(2), current.Version)
}

func TestLocalFirstStorePubSubPropagates(t *testing.T) {
	store, _ := newTestStore(t)

	ch, err := store.Subscribe("cb")
	require.NoError(t, err)

	record := gobreaker.StateRecord{
		Version:    4,
		State:      gobreaker.StateOpen,
		InstanceID: "a",
		UpdatedAt:  time.Now(),
	}
	require.NoError(t, store.Publish("cb", record))

	select {
	case received := <-ch:
		require.Equal(t, gobreaker.StateOpen, received.State)
		require.Equal(t, uint64(4), received.Version)
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive published record")
	}

	require.NoError(t, store.Close())
}

func TestLocalFirstBreakerEndToEndAcrossInstances(t *testing.T) {
	mr := miniredis.RunT(t)

	newBreaker := func(id string) (*gobreaker.LocalFirstCircuitBreaker[any], *LocalFirstStore) {
		client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		store := NewLocalFirstStore(client)
		cb, err := gobreaker.NewLocalFirstCircuitBreaker[any](store, gobreaker.LocalFirstSettings{
			Settings: gobreaker.Settings{
				Name:    "downstream",
				Timeout: time.Second,
				ReadyToTrip: func(c gobreaker.Counts) bool {
					return c.ConsecutiveFailures >= 2
				},
			},
			InstanceID:   id,
			SyncInterval: 100 * time.Millisecond,
		})
		require.NoError(t, err)
		return cb, store
	}

	a, storeA := newBreaker("a")
	b, storeB := newBreaker("b")
	t.Cleanup(func() {
		_ = a.Close()
		_ = b.Close()
	})

	for range 2 {
		_, err := a.Execute(func() (any, error) {
			return nil, errBoom
		})
		require.Error(t, err)
	}

	require.Equal(t, gobreaker.StateOpen, a.State())
	require.Eventually(t, func() bool {
		return b.State() == gobreaker.StateOpen
	}, 2*time.Second, 10*time.Millisecond, "peer B must converge via Redis Pub/Sub")

	// The shared record carries only state metadata, never request counts.
	record, err := storeA.GetState("gobreaker:localfirst:downstream")
	require.NoError(t, err)
	require.Equal(t, gobreaker.StateOpen, record.State)
	require.Equal(t, "a", record.InstanceID)

	_ = storeA
	_ = storeB
}

var errBoom = errors.New("downstream boom")
