package bigcache

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkGetWithLoaderHit(b *testing.B) {
	cache, _ := New(context.Background(), DefaultConfig(5*time.Second))
	defer cache.Close()

	key := "key"
	if err := cache.Set(key, []byte("value")); err != nil {
		b.Fatal(err)
	}

	loader := func(string) ([]byte, error) {
		b.Fatal("loader must not run on a cache hit")
		return nil, nil
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := cache.GetWithLoader(key, loader); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkGetWithLoaderMissCoalesced(b *testing.B) {
	cache, _ := New(context.Background(), DefaultConfig(5*time.Second))
	defer cache.Close()

	var loads atomic.Int64
	loader := func(key string) ([]byte, error) {
		loads.Add(1)
		return []byte("value"), nil
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := cache.GetWithLoader("key", loader); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.ReportMetric(float64(loads.Load()), "loads")
}
