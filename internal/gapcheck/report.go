package gapcheck

import "time"

// Views are the status pages compared in every run.
var Views = []string{"careful", "telemetry_only", "naive", "naive_with_age"}

// Measure is one view's record for one region in one run.
type Measure struct {
	// DetectionS: seconds from the fault's start until the view first says
	// what the answer key says. -1 if it never does.
	DetectionS float64 `json:"detection_s"`
	// FalseHealthyS: seconds the view said healthy while the answer key
	// didn't.
	FalseHealthyS float64 `json:"false_healthy_s"`
	// FalseAlarmS: seconds the view said failing or down while the answer
	// key didn't.
	FalseAlarmS float64 `json:"false_alarm_s"`
	// WrongS: seconds the view disagreed with the answer key at all.
	WrongS float64 `json:"wrong_s"`
	// LeftHealthyS: seconds from the fault's start until the view first
	// stops saying healthy. -1 if it never does.
	LeftHealthyS float64 `json:"left_healthy_s"`
	// ClearS: seconds from the fault's end until the view first says healthy
	// again. -1 if it never does.
	ClearS float64 `json:"clear_s"`
}

// Measurer accumulates a run's ticks into measures.
type Measurer struct {
	s Scenario
	m map[string]map[string]*Measure // view -> region
}

// NewMeasurer starts empty measures for a scenario.
func NewMeasurer(s Scenario) *Measurer {
	mr := &Measurer{s: s, m: map[string]map[string]*Measure{}}
	for _, v := range Views {
		mr.m[v] = map[string]*Measure{}
		for _, r := range Regions {
			mr.m[v][r] = &Measure{DetectionS: -1, LeftHealthyS: -1, ClearS: -1}
		}
	}
	return mr
}

// View returns what a view said in a region at a tick.
func View(t Tick, view, region string) Verdict {
	switch view {
	case "careful":
		return t.Careful[region].Verdict
	case "telemetry_only":
		return t.Careful[region].TelemetryOnly
	case "naive":
		return t.Naive[region]
	default:
		return t.NaiveAge[region]
	}
}

// WarmUp is left out of every measure: no view can have evidence before the
// first exports, canaries and edge minute arrive.
const WarmUp = time.Minute

// Add folds one tick in.
func (mr *Measurer) Add(t Tick) {
	if t.At < WarmUp {
		return
	}
	for _, v := range Views {
		for _, r := range Regions {
			m, got, want := mr.m[v][r], View(t, v, r), t.Expected[r]
			if got != want {
				m.WrongS++
				if got == Healthy {
					m.FalseHealthyS++
				}
				if (got == Failing || got == Down) && want != Failing && want != Down {
					m.FalseAlarmS++
				}
			}
			if r == mr.s.Region && t.At >= FaultStart && t.At < FaultEnd && m.DetectionS < 0 && got == mr.s.During {
				m.DetectionS = (t.At - FaultStart).Seconds()
			}
			if r == mr.s.Region && t.At >= FaultStart && t.At < FaultEnd && m.LeftHealthyS < 0 && got != Healthy {
				m.LeftHealthyS = (t.At - FaultStart).Seconds()
			}
			if r == mr.s.Region && t.At >= FaultEnd && m.ClearS < 0 && got == Healthy {
				m.ClearS = (t.At - FaultEnd).Seconds()
			}
		}
	}
}

// Result is the measures by view and region.
func (mr *Measurer) Result() map[string]map[string]Measure {
	out := map[string]map[string]Measure{}
	for v, rs := range mr.m {
		out[v] = map[string]Measure{}
		for r, m := range rs {
			out[v][r] = *m
		}
	}
	return out
}
