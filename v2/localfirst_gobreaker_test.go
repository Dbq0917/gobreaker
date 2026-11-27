package gobreaker

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeLocalFirstStore is an in-process LocalFirstStore used to verify the
// coordination semantics without a Redis dependency.
type fakeLocalFirstStore struct {
	mu      sync.Mutex
	records map[string]StateRecord
	subs    map[string][]chan StateRecord
	closed  bool
}

func newFakeLocalFirstStore() *fakeLocalFirstStore {
	return &fakeLocalFirstStore{
		records: map[string]StateRecord{},
		subs:    map[string][]chan StateRecord{},
	}
}

func (f *fakeLocalFirstStore) GetState(name string) (StateRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.records[name], nil
}

func (f *fakeLocalFirstStore) CompareAndSwapState(name string, expected uint64, next StateRecord) (StateRecord, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	current := f.records[name]
	if current.Version != expected {
		return current, false, nil
	}
	next.Version = expected + 1
	f.records[name] = next
	return next, true, nil
}

func (f *fakeLocalFirstStore) Subscribe(name string) (<-chan StateRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	ch := make(chan StateRecord, 16)
	f.subs[name] = append(f.subs[name], ch)
	return ch, nil
}

func (f *fakeLocalFirstStore) Publish(name string, record StateRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	for _, ch := range f.subs[name] {
		select {
		case ch <- record:
		default:
		}
	}
	return nil
}

func (f *fakeLocalFirstStore) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

// publishRemote simulates an event produced by another instance, bypassing
// the local breaker's own publish path.
func (f *fakeLocalFirstStore) publishRemote(name string, record StateRecord) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.records[name] = record
	for _, ch := range f.subs[name] {
		select {
		case ch <- record:
		default:
		}
	}
}

func (f *fakeLocalFirstStore) snapshot(name string) StateRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.records[name]
}

func localFirstSettings(id string) LocalFirstSettings {
	return LocalFirstSettings{
		Settings: Settings{
			Name:    "svc",
			Timeout: time.Second,
			ReadyToTrip: func(c Counts) bool {
				return c.ConsecutiveFailures >= 2
			},
		},
		InstanceID:        id,
		SyncInterval:      50 * time.Millisecond,
		NotificationQueue: 8,
	}
}

func failN(t *testing.T, lcb *LocalFirstCircuitBreaker[any], n int) {
	t.Helper()
	for range n {
		_, err := lcb.Execute(func() (any, error) {
			return nil, errSentinel
		})
		require.Error(t, err)
	}
}

var errSentinel = assert.AnError

func TestLocalFirstHotPathDoesNotTouchStoreUntilTransition(t *testing.T) {
	store := newCountingStore()
	lcb, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("a"))
	require.NoError(t, err)
	defer lcb.Close()

	baseline := store.calls()

	_, err = lcb.Execute(func() (any, error) {
		return "ok", nil
	})
	require.NoError(t, err)

	assert.Equal(t, baseline, store.calls(), "successful closed-state requests must not reach the store")
	assert.Equal(t, StateClosed, lcb.State())
}

func TestLocalFirstTransitionPublishesAndPeerConverges(t *testing.T) {
	store := newFakeLocalFirstStore()

	a, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("a"))
	require.NoError(t, err)
	b, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("b"))
	require.NoError(t, err)
	defer a.Close()
	defer b.Close()

	failN(t, a, 2)

	require.Eventually(t, func() bool {
		return b.State() == StateOpen
	}, time.Second, 5*time.Millisecond, "peer must learn about Open via push")

	assert.Equal(t, StateOpen, a.State())
	assert.Equal(t, StateOpen, b.State())

	record := a.SharedState()
	assert.Equal(t, uint64(1), record.Version)
	assert.Equal(t, "a", record.InstanceID)
}

func TestLocalFirstPeriodicSyncHealsMissedNotification(t *testing.T) {
	store := newFakeLocalFirstStore()

	lcb, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("lonely"))
	require.NoError(t, err)
	defer lcb.Close()

	// Simulate a remote transition that happens while no usable notification
	// is delivered: only the periodic read can discover it.
	store.publishRemote(lcb.key(), StateRecord{
		Version:    7,
		State:      StateOpen,
		InstanceID: "remote",
		UpdatedAt:  time.Now(),
		Expiry:     time.Now().Add(time.Minute),
	})

	require.Eventually(t, func() bool {
		return lcb.State() == StateOpen
	}, time.Second, 5*time.Millisecond)
	assert.Equal(t, uint64(7), lcb.SharedState().Version)
}

func TestLocalFirstBootstrapAdoptsExistingOpenState(t *testing.T) {
	store := newFakeLocalFirstStore()
	store.records["gobreaker:localfirst:svc"] = StateRecord{
		Version:    3,
		State:      StateOpen,
		InstanceID: "older-instance",
		UpdatedAt:  time.Now(),
		Expiry:     time.Now().Add(time.Minute),
	}

	lcb, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("newbie"))
	require.NoError(t, err)
	defer lcb.Close()

	assert.Equal(t, StateOpen, lcb.State(), "fresh instance must join the cluster view immediately")
}

func TestLocalFirstStaleRecordIsIgnored(t *testing.T) {
	store := newFakeLocalFirstStore()
	lcb, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("self"))
	require.NoError(t, err)
	defer lcb.Close()

	failN(t, lcb, 2)
	require.Equal(t, StateOpen, lcb.State())

	openVersion := lcb.SharedState().Version
	store.publishRemote(lcb.key(), StateRecord{
		Version:    openVersion, // same-or-older than the Open record we produced
		State:      StateClosed,
		InstanceID: "remote",
	})

	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, StateOpen, lcb.State(), "an older record must not roll the breaker back")
}

func TestLocalFirstOpenOverridesClosedOnCasConflict(t *testing.T) {
	store := newFakeLocalFirstStore()

	a, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("a"))
	require.NoError(t, err)
	b, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("b"))
	require.NoError(t, err)
	defer a.Close()
	defer b.Close()

	// Advance the shared version behind A's back so its first CAS fails.
	store.mu.Lock()
	store.records[a.key()] = StateRecord{
		Version:    5,
		State:      StateClosed,
		InstanceID: "external",
	}
	store.mu.Unlock()

	failN(t, a, 2)

	require.Eventually(t, func() bool {
		return store.snapshot(a.key()).State == StateOpen
	}, time.Second, 5*time.Millisecond)

	require.Eventually(t, func() bool {
		return b.State() == StateOpen
	}, time.Second, 5*time.Millisecond)
}

func TestLocalFirstCountsStayLocal(t *testing.T) {
	store := newFakeLocalFirstStore()
	lcb, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("a"))
	require.NoError(t, err)
	defer lcb.Close()

	_, err = lcb.Execute(func() (any, error) { return nil, nil })
	require.NoError(t, err)

	record := lcb.SharedState()
	assert.Equal(t, uint64(0), record.Version, "request counts must never be written to shared storage")
	assert.Equal(t, StateClosed, lcb.State())
}

func TestLocalFirstCloseIsIdempotent(t *testing.T) {
	store := newFakeLocalFirstStore()
	lcb, err := NewLocalFirstCircuitBreaker[any](store, localFirstSettings("a"))
	require.NoError(t, err)

	require.NoError(t, lcb.Close())
	require.NoError(t, lcb.Close())
}

// countingStore wraps the fake and counts coordination calls so tests can
// assert that the request hot path performs zero store operations.
type countingStore struct {
	*fakeLocalFirstStore
	mu    sync.Mutex
	count int
}

func newCountingStore() *countingStore {
	return &countingStore{fakeLocalFirstStore: newFakeLocalFirstStore()}
}

func (c *countingStore) touch() {
	c.mu.Lock()
	c.count++
	c.mu.Unlock()
}

func (c *countingStore) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count
}

func (c *countingStore) GetState(name string) (StateRecord, error) {
	c.touch()
	return c.fakeLocalFirstStore.GetState(name)
}

func (c *countingStore) CompareAndSwapState(name string, expected uint64, next StateRecord) (StateRecord, bool, error) {
	c.touch()
	return c.fakeLocalFirstStore.CompareAndSwapState(name, expected, next)
}

func (c *countingStore) Publish(name string, record StateRecord) error {
	c.touch()
	return c.fakeLocalFirstStore.Publish(name, record)
}
