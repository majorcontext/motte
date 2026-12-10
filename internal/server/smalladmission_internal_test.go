package server

import "testing"

func TestAdmissionClosesAtTheHighWaterAndOpensAtTheLowWater(t *testing.T) {
	t.Parallel()
	a := newSmallAdmission()
	a.added("r", smallHighWater)
	if !a.open("r") {
		t.Fatal("closed at the high-water mark itself")
	}
	a.added("r", 1)
	if a.open("r") || !a.open("other") {
		t.Fatalf("open(r) = %v, open(other) = %v after the high-water mark", a.open("r"), a.open("other"))
	}
	a.drained("r", smallHighWater-smallLowWater, false)
	if a.open("r") {
		t.Fatal("opened above the low-water mark")
	}
	a.drained("r", 2, false)
	if !a.open("r") {
		t.Fatal("still closed below the low-water mark")
	}
	a.added("r", smallHighWater+1)
	a.drained("r", 0, true)
	if !a.open("r") {
		t.Fatal("an empty repo is still closed")
	}
}
