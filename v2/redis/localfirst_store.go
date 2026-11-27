package redis

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
)

// casScript atomically swaps the record only when the stored version
// matches the expected version. A missing key is treated as version 0.
// Returns [1, storedJson] on success and [0, storedJson] on conflict.
var casScript = redis.NewScript(`
local key = KEYS[1]
local expected = tonumber(ARGV[1])
local payload = ARGV[2]

local raw = redis.call("GET", key)
local current = 0
if raw then
	current = cjson.decode(raw)["version"]
end

if current ~= expected then
	return {0, raw}
end

redis.call("SET", key, payload)
return {1, payload}
`)

// LocalFirstStore implements gobreaker.LocalFirstStore on top of Redis.
//
// The record lives in one key; state changes are also published on a
// companion channel so peers converge in milliseconds instead of waiting
// for their periodic read.
type LocalFirstStore struct {
	client redis.UniversalClient
	ctx    context.Context

	mu     sync.Mutex
	subs   map[string]*subscription
	closed bool
}

type subscription struct {
	ch     chan gobreaker.StateRecord
	cancel context.CancelFunc
}

// NewLocalFirstStore builds a coordination store from an existing client.
func NewLocalFirstStore(client redis.UniversalClient) *LocalFirstStore {
	return &LocalFirstStore{
		client: client,
		ctx:    context.Background(),
		subs:   map[string]*subscription{},
	}
}

func stateKey(name string) string {
	return name + ":state"
}

func channelKey(name string) string {
	return name + ":events"
}

// GetState returns the shared record. A missing key yields a zero-value
// record (version 0) and no error.
func (s *LocalFirstStore) GetState(name string) (gobreaker.StateRecord, error) {
	var record gobreaker.StateRecord
	data, err := s.client.Get(s.ctx, stateKey(name)).Bytes()
	if err == redis.Nil {
		return record, nil
	}
	if err != nil {
		return record, err
	}
	err = json.Unmarshal(data, &record)
	return record, err
}

// CompareAndSwapState runs the version check and write atomically in Lua.
func (s *LocalFirstStore) CompareAndSwapState(name string, expected uint64, next gobreaker.StateRecord) (gobreaker.StateRecord, bool, error) {
	payload, err := json.Marshal(next)
	if err != nil {
		return gobreaker.StateRecord{}, false, err
	}

	res, err := casScript.Run(s.ctx, s.client, []string{stateKey(name)}, expected, payload).Slice()
	if err != nil {
		return gobreaker.StateRecord{}, false, err
	}

	swapped, _ := res[0].(int64)
	raw, _ := res[1].(string)

	var current gobreaker.StateRecord
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &current); err != nil {
			return gobreaker.StateRecord{}, false, err
		}
	}
	return current, swapped == 1, nil
}

// Subscribe starts a Pub/Sub listener. One listener per breaker name is
// shared even if several breakers on this process use the same name.
func (s *LocalFirstStore) Subscribe(name string) (<-chan gobreaker.StateRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if sub, ok := s.subs[name]; ok {
		return sub.ch, nil
	}

	ctx, cancel := context.WithCancel(s.ctx)
	sub := &subscription{
		ch:     make(chan gobreaker.StateRecord, 32),
		cancel: cancel,
	}
	s.subs[name] = sub

	pubsub := s.client.Subscribe(ctx, channelKey(name))
	go func() {
		defer func() {
			_ = pubsub.Close()
			s.mu.Lock()
			if current := s.subs[name]; current == sub {
				delete(s.subs, name)
				close(sub.ch)
			}
			s.mu.Unlock()
		}()

		ch := pubsub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var record gobreaker.StateRecord
				if err := json.Unmarshal([]byte(msg.Payload), &record); err != nil {
					continue
				}
				select {
				case sub.ch <- record:
				default:
					// Drop on a full buffer: the periodic read heals it.
				}
			}
		}
	}()

	return sub.ch, nil
}

// Publish announces a local transition with best-effort delivery.
func (s *LocalFirstStore) Publish(name string, record gobreaker.StateRecord) error {
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return s.client.Publish(s.ctx, channelKey(name), payload).Err()
}

// Close terminates all subscriptions. The Redis client itself is owned by
// the caller and is not closed here.
func (s *LocalFirstStore) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	subs := s.subs
	s.subs = map[string]*subscription{}
	s.mu.Unlock()

	for _, sub := range subs {
		sub.cancel()
	}

	// Give listeners a moment to drain so Close is deterministic in tests.
	deadline := time.Now().Add(500 * time.Millisecond)
	for _, sub := range subs {
		for {
			select {
			case <-sub.ch:
			default:
				goto done
			}
			if time.Now().After(deadline) {
				goto done
			}
		}
	done:
	}
	return nil
}
