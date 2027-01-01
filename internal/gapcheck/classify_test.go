package gapcheck

import (
	"testing"
	"time"
)

const s = time.Second

func fresh(c *Classifier, region string, upTo time.Duration) {
	for t := 10 * s; t <= upTo; t += 10 * s {
		c.AddPoint(Point{Region: region, SampleTime: t, Arrival: t + s, Requests: 200, Errors: 1})
	}
}

// A point whose sample time was already seen is a replay: ignored.
func TestRepeatedSampleIsIgnored(t *testing.T) {
	c := NewClassifier(DefaultLimits)
	fresh(c, "a", 60*s)
	c.AddPoint(Point{Region: "a", SampleTime: 30 * s, Arrival: 200 * s, Requests: 200})
	if c.Duplicates("a") != 1 {
		t.Fatalf("duplicates %d", c.Duplicates("a"))
	}
}

// An old sample arriving now fills in history but doesn't make the region
// fresh: that's what an arrival-time check gets wrong.
func TestOldSampleDoesNotResetFreshness(t *testing.T) {
	c := NewClassifier(DefaultLimits)
	fresh(c, "a", 60*s)
	c.AddProbe(Probe{Region: "a", ID: 1, SentAt: 170 * s, Arrival: 171 * s, OK: true})
	c.AddPoint(Point{Region: "a", SampleTime: 5 * s, Arrival: 180 * s, Requests: 200})
	st := c.Evaluate("a", 180*s)
	if st.Path != "stale" || st.Verdict != TelemetryStale {
		t.Fatalf("got %s %s, want stale telemetry_stale: %v", st.Path, st.Verdict, st.Reasons)
	}
	if m := c.Minutes("a", 1); m[0].Late != 1 {
		t.Fatalf("the old sample should show as late data, got %+v", m[0])
	}
}

// A replayed canary marker can't prove the path: freshness follows the
// canary's send time, not the marker's arrival.
func TestOldCanaryMarkerDoesNotProveThePath(t *testing.T) {
	c := NewClassifier(DefaultLimits)
	c.AddProbe(Probe{Region: "a", ID: 1, SentAt: 30 * s, Arrival: 31 * s, OK: true})
	c.AddPoint(Point{Region: "a", SampleTime: 40 * s, Arrival: 41 * s, Canaries: []int{1}})
	c.AddProbe(Probe{Region: "a", ID: 9, SentAt: 270 * s, Arrival: 271 * s, OK: true})
	c.AddPoint(Point{Region: "a", SampleTime: 45 * s, Arrival: 280 * s, Canaries: []int{1}})
	if st := c.Evaluate("a", 280*s); st.Path != "stale" {
		t.Fatalf("path %s, canary lag %.0f", st.Path, st.CanaryLagS)
	}
}

// With no traffic, the canary's marker is the only proof the pipeline works.
func TestZeroTrafficIsIdleOnlyWhenTheCanaryComesThrough(t *testing.T) {
	c := NewClassifier(DefaultLimits)
	c.AddEdge(EdgeMinute{Region: "a", Start: 0, Arrival: 65 * s})
	c.AddProbe(Probe{Region: "a", ID: 1, SentAt: 60 * s, Arrival: 61 * s, OK: true})
	if st := c.Evaluate("a", 66*s); st.Verdict != TelemetryStale {
		t.Fatalf("before the marker: %s", st.Verdict)
	}
	c.AddPoint(Point{Region: "a", SampleTime: 70 * s, Arrival: 71 * s, Canaries: []int{1}})
	if st := c.Evaluate("a", 72*s); st.Verdict != Idle {
		t.Fatalf("after the marker: %s %v", st.Verdict, st.Reasons)
	}
}

// Down needs evidence from outside the pipeline, not just silence.
func TestSilenceIsNotDown(t *testing.T) {
	c := NewClassifier(DefaultLimits)
	fresh(c, "a", 60*s)
	if st := c.Evaluate("a", 400*s); st.Verdict != Unknown {
		t.Fatalf("silence: %s", st.Verdict)
	}
	c.AddProbe(Probe{Region: "a", ID: 1, SentAt: 390 * s, Arrival: 391 * s})
	c.AddProbe(Probe{Region: "a", ID: 2, SentAt: 420 * s, Arrival: 421 * s})
	if st := c.Evaluate("a", 421*s); st.Verdict != Down || st.Where != "service" {
		t.Fatalf("two failed canaries: %s %q", st.Verdict, st.Where)
	}
}

// An edge minute full of refusals is history once a newer canary succeeds.
func TestNewerCanaryOutweighsAnOldEdgeMinute(t *testing.T) {
	c := NewClassifier(DefaultLimits)
	c.AddEdge(EdgeMinute{Region: "a", Start: 0, Arrival: 65 * s, Total: 1200, Errors: 1200})
	c.AddProbe(Probe{Region: "a", ID: 1, SentAt: 60 * s, Arrival: 61 * s})
	c.AddProbe(Probe{Region: "a", ID: 2, SentAt: 90 * s, Arrival: 91 * s, OK: true})
	if st := c.Evaluate("a", 92*s); st.Verdict == Failing || st.Verdict == Down {
		t.Fatalf("got %s after a newer success", st.Verdict)
	}
}

// Where the break is, from the collector's own metrics.
func TestWhere(t *testing.T) {
	for _, tc := range []struct {
		stats *CollectorStats
		want  string
	}{
		{nil, "collector unreachable"},
		{&CollectorStats{Region: "a", At: 290 * s, Queue: 12, Oldest: 120 * s}, "collector to backend"},
		{&CollectorStats{Region: "a", At: 290 * s}, "service to collector"},
	} {
		c := NewClassifier(DefaultLimits)
		fresh(c, "a", 60*s)
		c.AddProbe(Probe{Region: "a", ID: 1, SentAt: 270 * s, Arrival: 271 * s, OK: true})
		if tc.stats != nil {
			c.AddStats(*tc.stats)
		}
		if st := c.Evaluate("a", 300*s); st.Where != tc.want {
			t.Errorf("stats %+v: where %q, want %q", tc.stats, st.Where, tc.want)
		}
	}
}
