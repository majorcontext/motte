package gitpack

import (
	"bytes"
	"context"
	"testing"
)

func TestGetChargedCallsChargeWithTheBytesEachLinkOfADeltaChainHolds(t *testing.T) {
	t.Parallel()
	b0 := bytes.Repeat([]byte("a"), 1000)
	r1 := bytes.Repeat([]byte("b"), 1200)
	r2 := bytes.Repeat([]byte("c"), 1500)
	d1 := insertDelta(len(b0), r1)
	d2 := insertDelta(len(r1), r2)
	pack := packOf(
		packEntry(3, len(b0), nil, b0),
		packEntry(7, len(d1), func() []byte { n := Hash(Blob, b0); return n[:] }(), d1),
		packEntry(7, len(d2), func() []byte { n := Hash(Blob, r1); return n[:] }(), d2),
	)
	idx, _, err := IndexPack(context.Background(), pack)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPack(idx, bytes.NewReader(pack))
	if err != nil {
		t.Fatal(err)
	}
	var charges []int64
	_, got, _, err := p.GetCharged(Hash(Blob, r2), func(n int64) error {
		charges = append(charges, n)
		return nil
	})
	if err != nil || !bytes.Equal(got, r2) {
		t.Fatalf("GetCharged = %d bytes, %v", len(got), err)
	}
	want := []int64{
		int64(len(b0)),
		int64(len(b0) + len(d1)),
		int64(len(b0) + len(d1) + len(r1)),
		int64(len(r1) + len(d2)),
		int64(len(r1) + len(d2) + len(r2)),
	}
	if len(charges) != len(want) {
		t.Fatalf("charges %v, want %v", charges, want)
	}
	for i := range want {
		if charges[i] != want[i] {
			t.Errorf("charge %d is %d, want %d (the base, the inflated delta and the result held at that point)", i, charges[i], want[i])
		}
	}
	if n, delta, err := p.Opening(Hash(Blob, r2)); err != nil || n != 0 || !delta {
		t.Errorf("Opening of a delta = %d, %v, %v, want 0 and a delta", n, delta, err)
	}
	if n, delta, err := p.Opening(Hash(Blob, b0)); err != nil || n != int64(len(b0)) || delta {
		t.Errorf("Opening of a whole object = %d, %v, %v, want its size", n, delta, err)
	}
	if n, err := p.Footprint(Hash(Blob, r2)); err != nil || n != MaxObjectBytes {
		t.Errorf("Footprint of a delta = %d, %v, want the largest object", n, err)
	}
}

func TestGetChargedStopsAtTheFirstErrorOfCharge(t *testing.T) {
	t.Parallel()
	b0 := bytes.Repeat([]byte("a"), 1000)
	r1 := bytes.Repeat([]byte("b"), 1200)
	d1 := insertDelta(len(b0), r1)
	n0 := Hash(Blob, b0)
	pack := packOf(packEntry(3, len(b0), nil, b0), packEntry(7, len(d1), n0[:], d1))
	idx, _, err := IndexPack(context.Background(), pack)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPack(idx, bytes.NewReader(pack))
	if err != nil {
		t.Fatal(err)
	}
	stop := context.Canceled
	calls := 0
	_, _, _, err = p.GetCharged(Hash(Blob, r1), func(n int64) error {
		calls++
		if n > 1500 {
			return stop
		}
		return nil
	})
	if err != stop || calls != 2 {
		t.Errorf("err %v after %d calls, want the error of charge as it is after 2 calls", err, calls)
	}
}

func TestGetChargedChargesAResultThatThePackCacheReturns(t *testing.T) {
	t.Parallel()
	b0 := bytes.Repeat([]byte("a"), 1000)
	r1 := bytes.Repeat([]byte("b"), 1200)
	d1 := insertDelta(len(b0), r1)
	n0 := Hash(Tree, b0)
	pack := packOf(packEntry(2, len(b0), nil, b0), packEntry(7, len(d1), n0[:], d1))
	idx, _, err := IndexPack(context.Background(), pack)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPack(idx, bytes.NewReader(pack))
	if err != nil {
		t.Fatal(err)
	}
	name := Hash(Tree, r1)
	if _, _, _, err := p.GetCharged(name, func(int64) error { return nil }); err != nil {
		t.Fatal(err)
	}
	var charges []int64
	if _, got, _, err := p.GetCharged(name, func(n int64) error { charges = append(charges, n); return nil }); err != nil || !bytes.Equal(got, r1) {
		t.Fatalf("second read: %d bytes, %v", len(got), err)
	}
	if len(charges) != 1 || charges[0] != int64(len(r1)) {
		t.Errorf("charges %v for a result that the cache returns, want [%d]", charges, len(r1))
	}
}
