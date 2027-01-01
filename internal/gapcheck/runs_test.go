package gapcheck

import (
	"testing"
	"time"
)

type run struct {
	s     Scenario
	res   map[string]map[string]Measure
	out   *Outcome
	ticks []Tick
}

func runAll(t *testing.T, seed uint64) []run {
	t.Helper()
	var rs []run
	for _, s := range Scenarios {
		mr := NewMeasurer(s)
		var ticks []Tick
		out := Run(s, seed, func(tk Tick) { mr.Add(tk); ticks = append(ticks, tk) })
		rs = append(rs, run{s, mr.Result(), out, ticks})
	}
	return rs
}

// Across 20 seeds, every fault reaches its verdict within 2 minutes, raises
// no false alarm beyond one second at a restart, and leaves the other region
// exactly right.
func TestEveryCaseAcrossSeeds(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		for _, r := range runAll(t, seed) {
			m := r.res["careful"][r.s.Region]
			if m.DetectionS < 0 || m.DetectionS > 120 {
				t.Errorf("seed %d %s: detection %.0f s", seed, r.s.Name, m.DetectionS)
			}
			if m.FalseAlarmS > 1 {
				t.Errorf("seed %d %s: %0.f s of false alarm", seed, r.s.Name, m.FalseAlarmS)
			}
			if m.FalseHealthyS > m.DetectionS {
				t.Errorf("seed %d %s: healthy %.0f s, longer than detection", seed, r.s.Name, m.FalseHealthyS)
			}
			for _, v := range Views {
				if w := r.res[v]["us-east"].WrongS; w != 0 {
					t.Errorf("seed %d %s: %s wrong for %.0f s in the other region", seed, r.s.Name, v, w)
				}
			}
		}
	}
}

// Once the fault has had time to show, the careful status says the answer
// key's verdict for the rest of the fault, every second.
func TestVerdictHoldsForTheWholeFault(t *testing.T) {
	for _, r := range runAll(t, 7) {
		start := FaultStart + time.Duration(r.res["careful"][r.s.Region].DetectionS)*time.Second
		for _, tk := range r.ticks {
			if tk.At >= start && tk.At < FaultEnd {
				if got := tk.Careful[r.s.Region].Verdict; got != r.s.During {
					t.Fatalf("%s at %s: %s, want %s", r.s.Name, tk.At, got, r.s.During)
				}
			}
		}
	}
}

// The replayed success changes nothing in the careful status, while an
// arrival-time freshness check goes back to healthy for two minutes.
func TestReplayedSuccessNeverResetsFreshness(t *testing.T) {
	rs := runAll(t, 3)
	var paused, replayed run
	for _, r := range rs {
		switch r.s.Name {
		case "exporter_paused":
			paused = r
		case "old_success_replayed":
			replayed = r
		}
	}
	if replayed.out.Ignored["eu-west"] != 1 {
		t.Fatalf("replay ignored %d times", replayed.out.Ignored["eu-west"])
	}
	for i := range paused.ticks {
		a, b := paused.ticks[i].Careful["eu-west"], replayed.ticks[i].Careful["eu-west"]
		if a.Verdict != b.Verdict || a.DataLagS != b.DataLagS {
			t.Fatalf("at %s the replay changed the status: %s/%.0f vs %s/%.0f", paused.ticks[i].At, a.Verdict, a.DataLagS, b.Verdict, b.DataLagS)
		}
	}
	extra := replayed.res["naive_with_age"]["eu-west"].FalseHealthyS - paused.res["naive_with_age"]["eu-west"].FalseHealthyS
	if extra < 100 {
		t.Fatalf("the arrival-time control should be fooled by the replay; extra healthy %.0f s", extra)
	}
}

// With every observation gone, the status says unknown: never down, never
// failing, and healthy only until the last evidence ages out.
func TestMonitorsLostIsUnknownNeverDown(t *testing.T) {
	for _, r := range runAll(t, 5) {
		if r.s.Fault != MonitorsLost {
			continue
		}
		for _, tk := range r.ticks {
			if v := tk.Careful["eu-west"].Verdict; v == Down || v == Failing {
				t.Fatalf("at %s: %s with no evidence", tk.At, v)
			}
			if tk.At >= FaultStart+2*time.Minute && tk.At < FaultEnd && tk.Careful["eu-west"].Verdict != Unknown {
				t.Fatalf("at %s: %s", tk.At, tk.Careful["eu-west"].Verdict)
			}
		}
	}
}

// After the exporter comes back, minutes the queue held show as late data
// and minutes it dropped show as gaps, and no minute is both.
func TestRecoveryShowsLateDataApartFromGaps(t *testing.T) {
	for _, r := range runAll(t, 2) {
		if r.s.Name != "exporter_paused" {
			continue
		}
		p := r.out.Pipeline["eu-west"]
		if p.Late != QueueSize || p.Lost != p.DroppedAtCollector || p.Lost == 0 {
			t.Fatalf("pipeline %+v", p)
		}
		late, gap := 0, 0
		for m, d := range r.out.Minutes["eu-west"] {
			inFault := m >= int(FaultStart/time.Minute) && m < int(FaultEnd/time.Minute)
			switch {
			case d.Late > 0 && d.OnTime > 0 && inFault:
				t.Errorf("minute %d is both late and on time", m)
			case d.Late > 0:
				late++
			case d.OnTime == 0:
				gap++
			}
		}
		if late != 10 || gap != 5 {
			t.Fatalf("late minutes %d, gap minutes %d; want 10 and 5", late, gap)
		}
	}
}
