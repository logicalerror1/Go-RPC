// Package cache is the shared in-memory cache used by both object stores in
// the Haystack-style file system. The directory caches id -> metadata and the
// photo store caches id -> image bytes. One implementation keeps the two
// services consistent: LRU eviction, optional TTL expiry, and lock-protected
// hit/miss counters that the /stats endpoints expose.
package cache

import (
	"container/list"
	"errors"
	"sync"
	"time"
)

// item is one cached value. expires is the zero time when TTL is disabled.
type item struct {
	key     string
	value   any
	expires time.Time
}

// Cache is a concurrency-safe, bounded LRU cache.
//
// The mutex is held only for map/list operations. Values are stored as `any`
// because the directory and the photo store cache different shapes; both use
// the same eviction and statistics logic.
type Cache struct {
	mu       sync.Mutex
	capacity int
	ttl      time.Duration
	entries  map[string]*list.Element
	order    *list.List // front = most recently used
	hits     uint64
	misses   uint64
}

// New creates a cache with at most capacity entries. A non-positive ttl
// disables expiration. A non-positive capacity is rejected.
func New(capacity int, ttl time.Duration) (*Cache, error) {
	if capacity <= 0 {
		return nil, errors.New("cache capacity must be positive")
	}
	if ttl < 0 {
		ttl = 0
	}
	return &Cache{
		capacity: capacity,
		ttl:      ttl,
		entries:  make(map[string]*list.Element),
		order:    list.New(),
	}, nil
}

// Get returns the cached value and refreshes its recency. Expired entries are
// removed and counted as misses.
func (c *Cache) Get(key string) (any, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	element, ok := c.entries[key]
	if !ok {
		c.misses++
		return nil, false
	}
	entry := element.Value.(*item)
	if !entry.expires.IsZero() && time.Now().After(entry.expires) {
		c.remove(element)
		c.misses++
		return nil, false
	}
	c.order.MoveToFront(element)
	c.hits++
	return entry.value, true
}

// Put inserts or replaces a value and makes it the most recently used entry.
// The least recently used entry is evicted when capacity is exceeded.
func (c *Cache) Put(key string, value any) {
	c.mu.Lock()
	defer c.mu.Unlock()

	expires := time.Time{}
	if c.ttl > 0 {
		expires = time.Now().Add(c.ttl)
	}
	if element, ok := c.entries[key]; ok {
		entry := element.Value.(*item)
		entry.value = value
		entry.expires = expires
		c.order.MoveToFront(element)
		return
	}
	c.entries[key] = c.order.PushFront(&item{key: key, value: value, expires: expires})
	for len(c.entries) > c.capacity {
		c.remove(c.order.Back())
	}
}

// Delete removes one entry. Missing keys are ignored.
func (c *Cache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element, ok := c.entries[key]; ok {
		c.remove(element)
	}
}

// Flush drops every entry while keeping the hit/miss counters. It is useful
// when a test or an operator wants to force the next read back to disk.
func (c *Cache) Flush() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]*list.Element)
	c.order.Init()
}

// Stats reports cumulative hits, misses, and the current entry count.
func (c *Cache) Stats() (hits, misses uint64, entries int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, len(c.entries)
}

// remove deletes an element. The caller must hold c.mu.
func (c *Cache) remove(element *list.Element) {
	if element == nil {
		return
	}
	entry := element.Value.(*item)
	delete(c.entries, entry.key)
	c.order.Remove(element)
}
