package store_test

import (
	"context"
	"slices"
	"strings"
)

func (b *memBucket) List(_ context.Context, prefix, after string, limit int) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var keys []string
	for k := range b.m {
		if strings.HasPrefix(k, prefix) && k > after {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys[:max(0, min(limit, len(keys)))], nil
}
