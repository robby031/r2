package storagecache

import (
	"context"
	"sync"
	"time"
)

type cacheKey struct {
	bucket   string
	resource string
}

type entry struct {
	mu        sync.Mutex
	value     any
	loaded    bool
	expiresAt time.Time
	loading   chan struct{}
}

type Store struct {
	mu      sync.Mutex
	entries map[cacheKey]*entry
}

func NewStore() *Store {
	return &Store{entries: make(map[cacheKey]*entry)}
}

func (s *Store) get(key cacheKey) *entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	item := s.entries[key]
	if item == nil {
		item = &entry{}
		s.entries[key] = item
	}
	return item
}

func (e *entry) invalidate() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.value = nil
	e.loaded = false
	e.expiresAt = time.Time{}
	if e.loading != nil {
		close(e.loading)
		e.loading = nil
	}
}

func (e *entry) isValid() bool {
	if !e.loaded {
		return false
	}
	return e.expiresAt.IsZero() || time.Now().Before(e.expiresAt)
}

func (e *entry) load(ctx context.Context, ttl time.Duration, loader func() (any, error)) (any, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e.mu.Lock()
		if e.isValid() {
			value := e.value
			e.mu.Unlock()
			return value, nil
		}
		if loading := e.loading; loading != nil {
			e.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-loading:
				continue
			}
		}
		loading := make(chan struct{})
		e.loading = loading
		e.mu.Unlock()

		value, err := e.read(loading, loader)
		e.mu.Lock()
		if e.loading != loading {
			e.mu.Unlock()
			continue
		}
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			e.value = value
			e.loaded = true
			if ttl > 0 {
				e.expiresAt = time.Now().Add(ttl)
			} else {
				e.expiresAt = time.Time{}
			}
		}
		e.loading = nil
		close(loading)
		e.mu.Unlock()
		return value, err
	}
}

func (e *entry) read(loading chan struct{}, loader func() (any, error)) (value any, err error) {
	completed := false
	defer func() {
		if !completed {
			e.mu.Lock()
			if e.loading == loading {
				e.loading = nil
				close(loading)
			}
			e.mu.Unlock()
		}
	}()
	value, err = loader()
	completed = true
	return
}

func GetOrLoad[T any](ctx context.Context, s *Store, bucket, resource string, ttl time.Duration, loader func() (T, error)) (T, error) {
	var zero T
	val, err := s.get(cacheKey{bucket: bucket, resource: resource}).load(ctx, ttl, func() (any, error) {
		return loader()
	})
	if err != nil {
		return zero, err
	}
	return val.(T), nil
}

func (s *Store) Invalidate(bucket, resource string) {
	s.get(cacheKey{bucket: bucket, resource: resource}).invalidate()
}

func (s *Store) InvalidateBucket(bucket string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, item := range s.entries {
		if key.bucket == bucket {
			item.invalidate()
		}
	}
}
