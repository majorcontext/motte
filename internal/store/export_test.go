package store

import "github.com/majorcontext/motte/internal/midx"

var MergeNeed = mergeNeed

func SizedLayer(objects int) midx.Entry { return midx.Entry{Objects: objects, Sizes: "midx/x.sz"} }

// OpCacheUsed is the charge that the op log cache holds.
func (s *Service) OpCacheUsed() int64 { return s.opcache.used.Load() }

// WriteEveryPut makes every put of s write its pack, held objects too.
func WriteEveryPut(s *Service) { s.heldCheck = 0 }

// SetFillBlobs sets the blobs that a bulk tree read gathers before a fill.
func SetFillBlobs(s *Service, n int) { s.fillBlobs = n }
