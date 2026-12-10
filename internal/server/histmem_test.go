package server

import (
	"errors"
	"testing"
)

func TestAHistoryReadIsCheckedAgainstWhatTheRequestHoldsAndItsPeak(t *testing.T) {
	t.Parallel()
	rows := 0
	m := &histMem{rows: &rows, held: historyBase + 4*10, cap: historyBase + 4*20}
	if err := m.check(10); err != nil {
		t.Errorf("a read inside the reservation: %v", err)
	}
	m.objects = 6
	var rs restart
	if err := m.check(10); !errors.As(err, &rs) || rs.need != historyBase+4*20 {
		t.Errorf("a read past the reservation on an empty page: %v, want a restart that needs the cap, %d", err, historyBase+4*20)
	}
	m.cap, m.held, m.objects = 100<<20, 16<<20, 0
	if err := m.check(5 << 20); !errors.As(err, &rs) || rs.need != 32<<20 {
		t.Errorf("a read that needs a little more than the reservation: %v, want a restart that doubles it to %d", err, 32<<20)
	}
	m.cap, m.held, m.objects = historyBase+4*20, historyBase+4*10, 6
	if err := m.check(15); !errors.Is(err, errPeak) {
		t.Errorf("a read past the peak: %v, want errPeak", err)
	}
	m.objects = 0
	if err := m.retain(4 * 11); !errors.As(err, &rs) || m.retained != 4*11 {
		t.Errorf("retained bytes past the reservation: %v, %d retained", err, m.retained)
	}
	m.release()
	if m.objects != 0 || m.retained != 0 || m.held != 0 {
		t.Errorf("after release: %d objects, %d retained, %d held; want none", m.objects, m.retained, m.held)
	}
}
