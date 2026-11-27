package gobreaker

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"
)

var (
	// ErrNoCoordStore is returned when no coordination store is configured.
	ErrNoCoordStore = errors.New("no coordination store")
	// ErrStopped is returned when the breaker has been closed via Close.
	ErrStopped = errors.New("circuit breaker stopped")
)

// StateRecord is the only piece of information shared between instances.
//
// Per-instance Counts are deliberately not shared: request accounting stays
// on the hot path inside the local breaker. The shared record only carries the
// cluster-visible state machine transition plus an optimistic version.
type StateRecord struct {
	// Version is a monotonically increasing version owned by the store.
	// CompareAndSwapState only succeeds when the stored version equals
	// ExpectedVersion.
	Version uint64 `json:"version"`
	// State is the cluster-visible circuit breaker state.
	State State `json:"state"`
	// Generation identifies the local generation that produced the record.
	// It lets receivers ignore their own writes echoed back over the bus.
	Generation uint64 `json:"generation"`
	// InstanceID is the writer that last modified the record.
	InstanceID string `json:"instance_id"`
	// UpdatedAt is the wall clock time of the last write.
	UpdatedAt time.Time `json:"updated_at"`
	// Expiry is the Open-state deadline after which probing is allowed.
	Expiry time.Time `json:"expiry"`
}

// LocalFirstStore is the coordination plane of a LocalFirstCircuitBreaker.
//
// Every method is called from background goroutines only, never from the
// request hot path. An implementation must be safe for concurrent use.
type LocalFirstStore interface {
	// GetState returns the current shared record. A zero Version means
	// that no record exists yet.
	GetState(name string) (StateRecord, error)
	// CompareAndSwapState writes next when the stored version matches
	// expected. On conflict it returns the currently stored record and
	// ok == false without applying the write.
	CompareAndSwapState(name string, expected uint64, next StateRecord) (current StateRecord, ok bool, err error)
	// Subscribe pushes remote state changes onto the returned channel.
	// The channel is closed when the subscription ends or Close is called.
	Subscribe(name string) (<-chan StateRecord, error)
	// Publish announces a locally produced state change to other instances.
	Publish(name string, record StateRecord) error
	// Close releases any background resources held by the store.
	Close() error
}

// LocalFirstSettings configures a LocalFirstCircuitBreaker.
type LocalFirstSettings struct {
	Settings
	// InstanceID uniquely identifies this instance. When empty a random ID
	// is generated. It is used to discard self-originated notifications.
	InstanceID string
	// SyncInterval is the periodic full read used to heal missed
	// notifications and store restarts. Defaults to 5s.
	SyncInterval time.Duration
	// NotificationQueue bounds the channel buffering remote notifications.
	// Defaults to 32.
	NotificationQueue int
}

func (s LocalFirstSettings) withDefaults() LocalFirstSettings {
	if s.SyncInterval <= 0 {
		s.SyncInterval = 5 * time.Second
	}
	if s.NotificationQueue <= 0 {
		s.NotificationQueue = 32
	}
	if s.InstanceID == "" {
		s.InstanceID = newInstanceID()
	}
	return s
}

func newInstanceID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "unknown"
	}
	return hex.EncodeToString(b[:])
}

// LocalFirstCircuitBreaker keeps the authoritative state machine in local
// memory and uses the shared store only to propagate state transitions.
//
// Execute and State never touch the store: coordination happens in
// background goroutines through periodic reads and push notifications.
type LocalFirstCircuitBreaker[T any] struct {
	cb       *CircuitBreaker[T]
	store    LocalFirstStore
	settings LocalFirstSettings

	mu       sync.RWMutex
	shared   StateRecord
	remoteCh <-chan StateRecord
	// localChanges carries transitions produced by the in-memory state
	// machine. The callback that feeds it runs while the breaker mutex is
	// held, so it must never block on store I/O.
	localChanges chan StateRecord

	stop chan struct{}
	done sync.WaitGroup

	closed    bool
	closeOnce sync.Once
}

// NewLocalFirstCircuitBreaker creates a local-first breaker and starts its
// background coordination loops. Call Close to stop them.
func NewLocalFirstCircuitBreaker[T any](store LocalFirstStore, st LocalFirstSettings) (*LocalFirstCircuitBreaker[T], error) {
	if store == nil {
		return nil, ErrNoCoordStore
	}
	st = st.withDefaults()

	lcb := &LocalFirstCircuitBreaker[T]{
		store:        store,
		settings:     st,
		stop:         make(chan struct{}),
		localChanges: make(chan StateRecord, st.NotificationQueue),
	}

	// Mirror every local transition into the coordination plane asynchronously.
	userCallback := st.OnStateChange
	st.OnStateChange = func(name string, from, to State) {
		lcb.enqueueLocalTransition(to)
		if userCallback != nil {
			userCallback(name, from, to)
		}
	}
	lcb.cb = NewCircuitBreaker[T](st.Settings)

	// Read once before subscribing so the initial cluster view is in place;
	// the second read after subscribing closes the bootstrap window.
	if err := lcb.bootstrap(); err != nil {
		return nil, err
	}
	remoteCh, err := store.Subscribe(lcb.key())
	if err != nil {
		return nil, err
	}
	lcb.remoteCh = remoteCh
	if err := lcb.bootstrap(); err != nil {
		return nil, err
	}

	lcb.done.Add(3)
	go lcb.notificationLoop()
	go lcb.syncLoop()
	go lcb.reportLoop()

	return lcb, nil
}

func (lcb *LocalFirstCircuitBreaker[T]) key() string {
	return "gobreaker:localfirst:" + lcb.cb.Name()
}

// bootstrap performs a single blocking read so a freshly started instance
// joins the cluster view immediately instead of waiting for the first tick.
func (lcb *LocalFirstCircuitBreaker[T]) bootstrap() error {
	record, err := lcb.store.GetState(lcb.key())
	if err != nil {
		return err
	}
	lcb.mu.Lock()
	lcb.shared = record
	lcb.mu.Unlock()

	if record.Version != 0 && record.State != StateClosed {
		lcb.applyRemote(record)
	}
	return nil
}

// Execute runs the request against the in-memory breaker only.
func (lcb *LocalFirstCircuitBreaker[T]) Execute(req func() (T, error)) (T, error) {
	return lcb.cb.Execute(req)
}

// State returns the local, in-memory state without touching the store.
func (lcb *LocalFirstCircuitBreaker[T]) State() State {
	return lcb.cb.State()
}

// Counts returns the local counters. They are never shared.
func (lcb *LocalFirstCircuitBreaker[T]) Counts() Counts {
	return lcb.cb.Counts()
}

// SharedState returns the last known cluster-visible record.
func (lcb *LocalFirstCircuitBreaker[T]) SharedState() StateRecord {
	lcb.mu.RLock()
	defer lcb.mu.RUnlock()
	return lcb.shared
}

// Name returns the breaker name.
func (lcb *LocalFirstCircuitBreaker[T]) Name() string {
	return lcb.cb.Name()
}

// enqueueLocalTransition hands a locally produced state change to the
// report loop. It is called while the breaker mutex is held and therefore
// only does a non-blocking channel send; if the queue is full the periodic
// read will still converge the cluster.
func (lcb *LocalFirstCircuitBreaker[T]) enqueueLocalTransition(to State) {
	if lcb.isStopped() {
		return
	}
	generation, expiry := lcb.cb.transitionSnapshot()
	record := StateRecord{
		State:      to,
		Generation: generation,
		InstanceID: lcb.settings.InstanceID,
		UpdatedAt:  time.Now(),
		Expiry:     expiry,
	}
	select {
	case lcb.localChanges <- record:
	default:
	}
}

// reportLoop owns every store write. Batching falls out naturally: only
// state transitions are enqueued, and the latest pending transition for the
// breaker is all that matters, so a burst of changes coalesces into one
// CAS + publish when the store is slow.
func (lcb *LocalFirstCircuitBreaker[T]) reportLoop() {
	defer lcb.done.Done()
	for {
		select {
		case <-lcb.stop:
			return
		case next := <-lcb.localChanges:
			lcb.reportWithRetry(next)
		}
	}
}

func (lcb *LocalFirstCircuitBreaker[T]) reportWithRetry(desired StateRecord) {
	for attempt := 0; attempt < 2; attempt++ {
		if lcb.isStopped() {
			return
		}

		lcb.mu.RLock()
		expected := lcb.shared.Version
		lcb.mu.RUnlock()

		desired.Version = expected + 1
		current, ok, err := lcb.store.CompareAndSwapState(lcb.key(), expected, desired)
		if err != nil {
			return
		}
		if ok {
			lcb.mu.Lock()
			lcb.shared = desired
			lcb.mu.Unlock()
			_ = lcb.store.Publish(lcb.key(), desired)
			return
		}

		// Lost the optimistic race: reconcile against the winner first, then
		// let the conflict rules decide whether our transition still wins.
		lcb.reconcile(current)
		if !lcb.shouldOverride(desired.State, current) {
			return
		}
		desired.Version = current.Version + 1
	}
}

func (lcb *LocalFirstCircuitBreaker[T]) notificationLoop() {
	defer lcb.done.Done()
	for {
		select {
		case <-lcb.stop:
			return
		case record, ok := <-lcb.remoteCh:
			if !ok {
				return
			}
			lcb.reconcile(record)
		}
	}
}

func (lcb *LocalFirstCircuitBreaker[T]) syncLoop() {
	defer lcb.done.Done()
	ticker := time.NewTicker(lcb.settings.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-lcb.stop:
			return
		case <-ticker.C:
			record, err := lcb.store.GetState(lcb.key())
			if err != nil {
				continue
			}
			lcb.reconcile(record)
		}
	}
}

// reconcile is the single entry point for every externally observed record
// (push or periodic pull) and therefore the only place conflict rules live.
func (lcb *LocalFirstCircuitBreaker[T]) reconcile(incoming StateRecord) {
	lcb.mu.Lock()
	current := lcb.shared
	// Anything strictly older is stale. The version is store-owned and
	// strictly increasing, so a lower version can never carry newer intent.
	if incoming.Version != 0 && incoming.Version <= current.Version {
		lcb.mu.Unlock()
		return
	}
	lcb.shared = incoming
	lcb.mu.Unlock()

	if incoming.Version == 0 {
		return
	}
	if incoming.InstanceID == lcb.settings.InstanceID {
		// Echo of our own publish: local machine is already in this state.
		return
	}
	lcb.applyRemote(incoming)
}

// applyRemote forces the local state machine to follow the cluster decision.
// Local Counts are preserved; only the state/generation boundary changes.
// The OnStateChange hook is intentionally not invoked: this transition did
// not originate locally, and re-entering the hook would re-publish the same
// record and create a notification loop.
func (lcb *LocalFirstCircuitBreaker[T]) applyRemote(record StateRecord) {
	local := lcb.cb.State()
	if local == record.State {
		return
	}

	lcb.cb.mutex.Lock()
	now := time.Now()
	switch record.State {
	case StateOpen:
		lcb.cb.setStateFromRemote(StateOpen, now)
		if !record.Expiry.IsZero() {
			lcb.cb.expiry = record.Expiry
		}
	case StateHalfOpen:
		lcb.cb.setStateFromRemote(StateHalfOpen, now)
	case StateClosed:
		lcb.cb.setStateFromRemote(StateClosed, now)
	}
	lcb.cb.mutex.Unlock()
}

// stateRank defines the safety ordering. Open dominates so that a real
// downstream failure detected by one instance is never masked by another
// instance's stale Closed view.
func stateRank(s State) int {
	switch s {
	case StateOpen:
		return 3
	case StateHalfOpen:
		return 2
	default:
		return 1
	}
}

// shouldOverride decides whether a locally produced transition still wins
// after losing a CAS race. Higher-ranked states always win; equal ranks defer
// to the stored writer to avoid two instances ping-ponging the same state.
func (lcb *LocalFirstCircuitBreaker[T]) shouldOverride(local State, stored StateRecord) bool {
	return stateRank(local) > stateRank(stored.State)
}

func (lcb *LocalFirstCircuitBreaker[T]) isStopped() bool {
	lcb.mu.RLock()
	defer lcb.mu.RUnlock()
	return lcb.closed
}

// Close stops the background loops and releases the subscription.
func (lcb *LocalFirstCircuitBreaker[T]) Close() error {
	var err error
	lcb.closeOnce.Do(func() {
		lcb.mu.Lock()
		lcb.closed = true
		lcb.mu.Unlock()

		close(lcb.stop)
		lcb.done.Wait()
		err = lcb.store.Close()
	})
	return err
}
