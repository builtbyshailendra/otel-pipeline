package gapcheck

import "testing"

// The answer key agrees with each scenario's stated expectation.
func TestExpectedDuringEachFault(t *testing.T) {
	for _, s := range Scenarios {
		got := Expected(TruthDuring(s.Fault))
		if got != s.During {
			t.Errorf("%s: answer key says %s, scenario says %s", s.Name, got, s.During)
		}
	}
	if got := Expected(TruthDuring(NoFault)); got != Healthy {
		t.Errorf("no fault: %s", got)
	}
}
