package cache

import (
	"sync"
	"testing"
	"time"
)

func TestNewRejectsInvalidCapacity(t *testing.T) {
	if _, err := New(0, time.Second); err == nil {
		t.Fatal("New(0) succeeded, want capacity error")
	}
	if _, err := New(-1, time.Second); err == nil {
		t.Fatal("New(-1) succeeded, want capacity error")
	}
}

func TestLRUEviction(t *testing.T) {
	cache, err := New(2, 0)
	if err != nil {
		t.Fatal(err)
	}
	cache.Put("a", 1)
	cache.Put("b", 2)
	if value, ok := cache.Get("a"); !ok || value != 1 {
		t.Fatalf("Get(a) = (%v, %v), want (1, true)", value, ok)
	}
	cache.Put("c", 3)

	if _, ok := cache.Get("b"); ok {
		t.Fatal("b survived eviction, want least recently used entry removed")
	}
	if value, ok := cache.Get("a"); !ok || value != 1 {
		t.Fatalf("Get(a) after eviction = (%v, %v), want (1, true)", value, ok)
	}
	if value, ok := cache.Get("c"); !ok || value != 3 {
		t.Fatalf("Get(c) = (%v, %v), want (3, true)", value, ok)
	}
}

func TestTTLExpiryAndStats(t *testing.T) {
	cache, err := New(4, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	cache.Put("photo", "bytes")
	if value, ok := cache.Get("photo"); !ok || value != "bytes" {
		t.Fatalf("Get(photo) = (%v, %v), want (bytes, true)", value, ok)
	}
	time.Sleep(35 * time.Millisecond)
	if _, ok := cache.Get("photo"); ok {
		t.Fatal("expired entry was returned")
	}
	hits, misses, entries := cache.Stats()
	if hits != 1 || misses != 1 || entries != 0 {
		t.Fatalf("Stats() = (%d, %d, %d), want (1, 1, 0)", hits, misses, entries)
	}
}

func TestPutUpdatesWithoutGrowing(t *testing.T) {
	cache, err := New(2, 0)
	if err != nil {
		t.Fatal(err)
	}
	cache.Put("id", "first")
	cache.Put("id", "second")
	_, _, entries := cache.Stats()
	if entries != 1 {
		t.Fatalf("entries = %d, want 1", entries)
	}
	if value, ok := cache.Get("id"); !ok || value != "second" {
		t.Fatalf("Get(id) = (%v, %v), want (second, true)", value, ok)
	}
	cache.Delete("missing")
	cache.Delete("id")
	if _, ok := cache.Get("id"); ok {
		t.Fatal("deleted entry was returned")
	}
}

func TestFlushKeepsCounters(t *testing.T) {
	cache, err := New(4, 0)
	if err != nil {
		t.Fatal(err)
	}
	cache.Put("id", 1)
	cache.Get("id")
	cache.Flush()
	if _, ok := cache.Get("id"); ok {
		t.Fatal("flushed entry was returned")
	}
	hits, misses, entries := cache.Stats()
	if hits != 1 || misses != 1 || entries != 0 {
		t.Fatalf("Stats() = (%d, %d, %d), want (1, 1, 0)", hits, misses, entries)
	}
}

func TestConcurrentAccess(t *testing.T) {
	cache, err := New(32, 0)
	if err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wait.Add(1)
		go func(worker int) {
			defer wait.Done()
			for index := 0; index < 200; index++ {
				key := string(rune('a' + (worker+index)%26))
				cache.Put(key, index)
				cache.Get(key)
				cache.Stats()
			}
		}(worker)
	}
	wait.Wait()
	_, _, entries := cache.Stats()
	if entries > 32 {
		t.Fatalf("entries = %d, exceeds capacity 32", entries)
	}
}
