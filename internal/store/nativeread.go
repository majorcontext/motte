package store

import (
	"bytes"
	"cmp"
	"slices"

	"go.majorcontext.com/motte/internal/npack"
)

type nativeRun struct {
	start, end int64
	recs       []npack.Entry
}

func (a *aheadBuf) planNative(key string, es []npack.Entry) ([]nativeRun, int) {
	es = slices.DeleteFunc(es, func(e npack.Entry) bool {
		return e.Stored == 0 || a.coverKey(key, int64(e.Offset), int64(e.Offset+e.Stored)) != nil
	})
	slices.SortFunc(es, func(a, b npack.Entry) int { return cmp.Compare(a.Offset, b.Offset) })
	var runs []nativeRun
	budget := int64(maxSpanBytes / 2)
	for i := 0; i < len(es); {
		start, end := int64(es[i].Offset), int64(es[i].Offset+es[i].Stored)
		j := i + 1
		for ; j < len(es) && int64(es[j].Offset) <= end+spanGap && int64(es[j].Offset+es[j].Stored)-start <= maxRun; j++ {
			end = max(end, int64(es[j].Offset+es[j].Stored))
		}
		if end-start > budget {
			return runs, len(es) - i
		}
		runs = append(runs, nativeRun{start, end, es[i:j]})
		budget -= end - start
		i = j
	}
	return runs, 0
}

func keepRecords(a *aheadBuf, key string, run nativeRun, d []byte) {
	for i := 0; i < len(run.recs); {
		from, to := int64(run.recs[i].Offset), int64(run.recs[i].Offset+run.recs[i].Stored)
		for i++; i < len(run.recs) && int64(run.recs[i].Offset) <= to; i++ {
			to = max(to, int64(run.recs[i].Offset+run.recs[i].Stored))
		}
		if from == run.start && to == run.end {
			a.keepKey(key, from, d)
		} else {
			a.keepKey(key, from, bytes.Clone(d[from-run.start:to-run.start]))
		}
	}
}
