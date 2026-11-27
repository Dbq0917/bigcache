package bigcache

import "sync"

// LoaderFunc loads a value for a key that is missing from the cache.
// A non-nil error signals a load failure: the error is handed to every
// caller coalesced on the key and nothing is written into the cache.
type LoaderFunc func(key string) ([]byte, error)

// loadCall represents one in-flight loader invocation shared by every
// caller requesting the same key while the loader is running.
type loadCall struct {
	done chan struct{}
	val  []byte
	err  error
}

// loadGroup coalesces concurrent loads of the same key so that only a single
// loader runs for a given key at any time. It is keyed by the string key and
// guarded by its own mutex, which is never held while a loader is executing
// and is fully independent of the cache shard locks.
type loadGroup struct {
	mu    sync.Mutex
	calls map[string]*loadCall
}

func newLoadGroup() *loadGroup {
	return &loadGroup{calls: make(map[string]*loadCall)}
}

// do runs loader for key, either as the leader that performs the load or as a
// waiter that blocks until the leader finishes and reuses its result.
//
// The leader's loader runs without holding the group mutex, so waiters for
// other keys and cache operations on any shard are never blocked by a slow
// loader. On return, leader reports whether this invocation actually ran the
// loader; waiters receive the leader's value and error with leader == false.
func (g *loadGroup) do(key string, loader LoaderFunc) (val []byte, err error, leader bool) {
	g.mu.Lock()
	if call, ok := g.calls[key]; ok {
		g.mu.Unlock()
		<-call.done
		return call.val, call.err, false
	}

	call := &loadCall{done: make(chan struct{})}
	g.calls[key] = call
	g.mu.Unlock()

	leader = true
	defer func() {
		// Make sure waiters are always released, even if the loader panics.
		close(call.done)

		g.mu.Lock()
		// Only remove our own call: a later load for the same key must not
		// be discarded from the map.
		if g.calls[key] == call {
			delete(g.calls, key)
		}
		g.mu.Unlock()
	}()

	call.val, call.err = loader(key)
	return call.val, call.err, true
}
