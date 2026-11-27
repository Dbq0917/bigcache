package bigcache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestCache(t *testing.T) *BigCache {
	t.Helper()
	cache, err := New(context.Background(), DefaultConfig(5*time.Second))
	noError(t, err)
	t.Cleanup(func() { _ = cache.Close() })
	return cache
}

func TestGetWithLoaderReturnsCachedEntryWithoutLoading(t *testing.T) {
	t.Parallel()

	cache := newTestCache(t)
	noError(t, cache.Set("key", []byte("cached")))

	var loads atomic.Int32
	entry, err := cache.GetWithLoader("key", func(string) ([]byte, error) {
		loads.Add(1)
		return []byte("loaded"), nil
	})

	noError(t, err)
	assertEqual(t, []byte("cached"), entry)
	assertEqual(t, int32(0), loads.Load())
}

func TestGetWithLoaderCoalescesConcurrentMisses(t *testing.T) {
	t.Parallel()

	cache := newTestCache(t)
	const waiters = 64

	var loads atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	loader := func(string) ([]byte, error) {
		loads.Add(1)
		close(started)
		<-release
		return []byte("loaded"), nil
	}

	results := make([][]byte, waiters)
	errs := make([]error, waiters)
	var wg sync.WaitGroup
	wg.Add(waiters)
	for i := 0; i < waiters; i++ {
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = cache.GetWithLoader("key", loader)
		}(i)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("loader was never started")
	}

	// Give coalesced waiters time to block on the in-flight load.
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	assertEqual(t, int32(1), loads.Load())
	for i := 0; i < waiters; i++ {
		noError(t, errs[i])
		assertEqual(t, []byte("loaded"), results[i])
	}

	// The leader's result is cached for later requests.
	cached, err := cache.Get("key")
	noError(t, err)
	assertEqual(t, []byte("loaded"), cached)
}

func TestGetWithLoaderPropagatesErrorAndDoesNotCacheIt(t *testing.T) {
	t.Parallel()

	cache := newTestCache(t)
	loadErr := errors.New("backend unavailable")

	var loads atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	loader := func(string) ([]byte, error) {
		loads.Add(1)
		close(started)
		<-release
		return nil, loadErr
	}

	const waiters = 16
	errs := make([]error, waiters)
	var wg sync.WaitGroup
	wg.Add(waiters)
	for i := 0; i < waiters; i++ {
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = cache.GetWithLoader("key", loader)
		}(i)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("loader was never started")
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	assertEqual(t, int32(1), loads.Load())
	for _, err := range errs {
		assertEqual(t, loadErr, err)
	}

	// Nothing was cached, and the next request retries the loader.
	_, err := cache.Get("key")
	assertEqual(t, ErrEntryNotFound, err)

	var recoveryLoads atomic.Int32
	entry, err := cache.GetWithLoader("key", func(string) ([]byte, error) {
		recoveryLoads.Add(1)
		return []byte("recovered"), nil
	})
	noError(t, err)
	assertEqual(t, []byte("recovered"), entry)
	assertEqual(t, int32(1), recoveryLoads.Load())
}

func TestGetWithLoaderDoesNotOverwriteConcurrentSet(t *testing.T) {
	t.Parallel()

	cache := newTestCache(t)

	started := make(chan struct{})
	release := make(chan struct{})
	loader := func(string) ([]byte, error) {
		close(started)
		<-release
		return []byte("stale-loader-value"), nil
	}

	done := make(chan struct{})
	go func() {
		cache.GetWithLoader("key", loader)
		close(done)
	}()

	<-started
	// The loader is in flight. Write a fresher value.
	noError(t, cache.Set("key", []byte("fresh-set-value")))
	close(release)
	<-done

	entry, err := cache.Get("key")
	noError(t, err)
	assertEqual(t, []byte("fresh-set-value"), entry)
}

func TestGetWithLoaderWaitsForSetButReturnsFreshValue(t *testing.T) {
	t.Parallel()

	cache := newTestCache(t)

	started := make(chan struct{})
	release := make(chan struct{})
	leaderLoader := func(string) ([]byte, error) {
		close(started)
		<-release
		return []byte("leader-value"), nil
	}

	var leaderErr error
	leaderDone := make(chan struct{})
	go func() {
		_, leaderErr = cache.GetWithLoader("key", leaderLoader)
		close(leaderDone)
	}()

	<-started

	waiterDone := make(chan struct{})
	var waiterEntry []byte
	var waiterErr error
	go func() {
		waiterEntry, waiterErr = cache.GetWithLoader("key", func(string) ([]byte, error) {
			t.Error("waiter must not run its own loader")
			return nil, nil
		})
		close(waiterDone)
	}()

	// Give the waiter time to join the in-flight call.
	time.Sleep(50 * time.Millisecond)
	noError(t, cache.Set("key", []byte("fresh-set-value")))
	close(release)

	<-leaderDone
	noError(t, leaderErr)
	<-waiterDone
	noError(t, waiterErr)
	assertEqual(t, []byte("fresh-set-value"), waiterEntry)

	entry, err := cache.Get("key")
	noError(t, err)
	assertEqual(t, []byte("fresh-set-value"), entry)
}

func TestGetWithLoaderDoesNotHoldShardLockWhileLoading(t *testing.T) {
	t.Parallel()

	cache := newTestCache(t)

	// Pin another key to the same shard as the loading key.
	hashedKey := cache.hash.Sum64("loading")
	otherKey := "other"
	for cache.hash.Sum64(otherKey)&cache.shardMask != hashedKey&cache.shardMask {
		otherKey = fmt.Sprintf("other-%d", time.Now().UnixNano())
	}

	started := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_, _ = cache.GetWithLoader("loading", func(string) ([]byte, error) {
			close(started)
			<-release
			return []byte("loaded"), nil
		})
	}()

	<-started

	// While the loader is blocked, reads and writes on another key in the same
	// shard must proceed immediately; holding the shard lock would deadlock here.
	noError(t, cache.Set(otherKey, []byte("other-value")))
	entry, err := cache.Get(otherKey)
	noError(t, err)
	assertEqual(t, []byte("other-value"), entry)

	close(release)
}

func TestGetWithLoaderRejectsNilLoader(t *testing.T) {
	t.Parallel()

	cache := newTestCache(t)
	_, err := cache.GetWithLoader("key", nil)
	if err == nil {
		t.Fatal("expected error for nil loader")
	}
}

func TestLoadGroupRetriesAfterFailedLoad(t *testing.T) {
	t.Parallel()

	group := newLoadGroup()
	var calls atomic.Int32
	loader := func(string) ([]byte, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("boom")
		}
		return []byte("ok"), nil
	}

	_, err, leader := group.do("key", loader)
	assertEqual(t, true, leader)
	if err == nil {
		t.Fatal("expected first load to fail")
	}

	val, err, leader := group.do("key", loader)
	noError(t, err)
	assertEqual(t, true, leader)
	assertEqual(t, []byte("ok"), val)
}
