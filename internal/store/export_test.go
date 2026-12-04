package store

import "github.com/majorcontext/motte/internal/midx"

var MergeNeed = mergeNeed

func SizedLayer(objects int) midx.Entry { return midx.Entry{Objects: objects, Sizes: "midx/x.sz"} }

// WriteEveryPut makes every put of s write its pack, held objects too.
func WriteEveryPut(s *Service) { s.heldCheck = 0 }
