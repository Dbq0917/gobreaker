package gobreaker

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxGroups       = 1024
	defaultIdleTimeout     = 10 * time.Minute
	defaultCleanupInterval = time.Minute
)

// GroupSettings configures CircuitBreakerGroup:
//
// Settings is the template used to create the CircuitBreaker of each group.
// If Settings.Name is not empty, the breaker of a group is named
// "<Name>/<key>" so that OnStateChange can tell groups apart.
//
// MaxGroups is the maximum number of groups held at the same time.
// When a new group is created at the limit, the least recently used
// group is evicted to make room. If MaxGroups is less than or equal to 0,
// it is set to 1024.
//
// IdleTimeout is the period after which a group that has not served
// any request is evicted. If IdleTimeout is less than or equal to 0,
// it is set to 10 minutes.
//
// CleanupInterval is the period between two sweeps of idle groups.
// If CleanupInterval is less than or equal to 0, it is set to 1 minute.
type GroupSettings struct {
	Settings
	MaxGroups       int
	IdleTimeout     time.Duration
	CleanupInterval time.Duration
}

// CircuitBreakerGroup manages one CircuitBreaker per key (e.g. tenant,
// backend, endpoint). Groups of the same key share a single state machine,
// while different keys are fully isolated: a tripped breaker only rejects
// requests of its own key.
//
// The number of groups is bounded and idle groups are evicted in the
// background. Evicting a group only drops its counters; requests already
// in flight keep their reference to the breaker and finish normally.
type CircuitBreakerGroup[K comparable, T any] struct {
	settings   Settings
	maxGroups  int
	idleNano   int64
	namePrefix string

	mu     sync.RWMutex
	groups map[K]*groupEntry[T]

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

type groupEntry[T any] struct {
	breaker  *CircuitBreaker[T]
	lastUsed atomic.Int64 // UnixNano of the last access
}

// NewCircuitBreakerGroup returns a new CircuitBreakerGroup configured with
// the given GroupSettings. Call Close to stop the background cleanup.
func NewCircuitBreakerGroup[K comparable, T any](st GroupSettings) *CircuitBreakerGroup[K, T] {
	g := &CircuitBreakerGroup[K, T]{
		settings:   st.Settings,
		maxGroups:  st.MaxGroups,
		idleNano:   int64(st.IdleTimeout),
		namePrefix: st.Name,
		groups:     make(map[K]*groupEntry[T]),
		stop:       make(chan struct{}),
	}

	if g.maxGroups <= 0 {
		g.maxGroups = defaultMaxGroups
	}
	if g.idleNano <= 0 {
		g.idleNano = int64(defaultIdleTimeout)
	}
	cleanupInterval := st.CleanupInterval
	if cleanupInterval <= 0 {
		cleanupInterval = defaultCleanupInterval
	}

	g.wg.Add(1)
	go g.janitor(cleanupInterval)

	return g
}

// Execute runs the given request through the CircuitBreaker of the group
// identified by key, creating the group on first use.
func (g *CircuitBreakerGroup[K, T]) Execute(key K, req func() (T, error)) (T, error) {
	return g.breakerFor(key).Execute(req)
}

// State returns the current state of the group identified by key.
// It returns StateClosed for a group that does not exist yet.
func (g *CircuitBreakerGroup[K, T]) State(key K) State {
	g.mu.RLock()
	entry, ok := g.groups[key]
	g.mu.RUnlock()
	if !ok {
		return StateClosed
	}
	return entry.breaker.State()
}

// Counts returns the internal counters of the group identified by key.
// The second return value reports whether the group exists.
func (g *CircuitBreakerGroup[K, T]) Counts(key K) (Counts, bool) {
	g.mu.RLock()
	entry, ok := g.groups[key]
	g.mu.RUnlock()
	if !ok {
		return Counts{}, false
	}
	return entry.breaker.Counts(), true
}

// GroupCount returns the number of groups currently held.
func (g *CircuitBreakerGroup[K, T]) GroupCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.groups)
}

// Remove drops the group identified by key, if it exists.
func (g *CircuitBreakerGroup[K, T]) Remove(key K) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.groups, key)
}

// Close stops the background cleanup of idle groups.
// It is safe to call Close multiple times; groups remain usable afterwards.
func (g *CircuitBreakerGroup[K, T]) Close() {
	g.stopOnce.Do(func() {
		close(g.stop)
	})
	g.wg.Wait()
}

func (g *CircuitBreakerGroup[K, T]) breakerFor(key K) *CircuitBreaker[T] {
	now := time.Now().UnixNano()

	g.mu.RLock()
	entry, ok := g.groups[key]
	g.mu.RUnlock()
	if ok {
		entry.lastUsed.Store(now)
		return entry.breaker
	}

	return g.addGroup(key, now)
}

func (g *CircuitBreakerGroup[K, T]) addGroup(key K, now int64) *CircuitBreaker[T] {
	g.mu.Lock()
	defer g.mu.Unlock()

	if entry, ok := g.groups[key]; ok {
		entry.lastUsed.Store(now)
		return entry.breaker
	}

	if len(g.groups) >= g.maxGroups {
		g.evictOldestLocked()
	}

	st := g.settings
	if g.namePrefix != "" {
		st.Name = fmt.Sprintf("%s/%v", g.namePrefix, key)
	}
	entry := &groupEntry[T]{breaker: NewCircuitBreaker[T](st)}
	entry.lastUsed.Store(now)
	g.groups[key] = entry
	return entry.breaker
}

// evictOldestLocked removes the least recently used group.
// The caller must hold g.mu for writing.
func (g *CircuitBreakerGroup[K, T]) evictOldestLocked() {
	var oldestKey K
	oldest := int64(0) // every lastUsed is > 0
	found := false
	for key, entry := range g.groups {
		lastUsed := entry.lastUsed.Load()
		if !found || lastUsed < oldest {
			oldestKey, oldest, found = key, lastUsed, true
		}
	}
	if found {
		delete(g.groups, oldestKey)
	}
}

func (g *CircuitBreakerGroup[K, T]) janitor(cleanupInterval time.Duration) {
	defer g.wg.Done()

	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-g.stop:
			return
		case now := <-ticker.C:
			g.evictIdle(now.UnixNano())
		}
	}
}

func (g *CircuitBreakerGroup[K, T]) evictIdle(now int64) {
	g.mu.Lock()
	defer g.mu.Unlock()

	for key, entry := range g.groups {
		if now-entry.lastUsed.Load() > g.idleNano {
			delete(g.groups, key)
		}
	}
}
