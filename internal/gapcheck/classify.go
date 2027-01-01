package gapcheck

import (
	"fmt"
	"slices"
	"time"
)

// Point is one export from a region's service, as the backend received it:
// request counts for the 10 seconds ending at SampleTime (delta temporality,
// so a quiet interval sends nothing), plus the IDs of canary calls the
// service handled in that interval.
type Point struct {
	Region     string
	SampleTime time.Duration
	Arrival    time.Duration
	Requests   int
	Errors     int
	Canaries   []int
}

// CollectorStats is the collector's own metrics, read by the monitor
// directly from the collector, not through the pipeline.
type CollectorStats struct {
	Region  string
	At      time.Duration
	Queue   int           // exports waiting for the backend
	Oldest  time.Duration // age of the oldest queued sample, 0 if empty
	Dropped int           // exports refused because the queue was full, total
}

// Probe is one canary call, reported by the prober, outside the pipeline.
type Probe struct {
	Region  string
	ID      int
	SentAt  time.Duration
	Arrival time.Duration
	OK      bool
}

// EdgeMinute is the load balancer's count of requests for one minute in one
// region, reported outside the pipeline. Errors include refused connections.
type EdgeMinute struct {
	Region  string
	Start   time.Duration
	Arrival time.Duration
	Total   int
	Errors  int
}

// Limits are how old each kind of evidence may be before it stops counting.
type Limits struct {
	Data       time.Duration // newest sample in the backend
	Canary     time.Duration // newest canary whose marker came through the pipeline, by send time
	Probe      time.Duration // newest canary result from the prober
	Edge       time.Duration // newest edge minute report
	Stats      time.Duration // newest read of the collector's own metrics
	LateAfter  time.Duration // a point arriving later than this after its sample is late
	ErrorRatio float64
	MinRequest int // fewer requests than this can't show an error ratio
}

// DefaultLimits fit a 10 s export interval, a canary every 30 s and edge
// counts every minute.
var DefaultLimits = Limits{
	Data:       45 * time.Second,
	Canary:     75 * time.Second,
	Probe:      75 * time.Second,
	Edge:       95 * time.Second,
	Stats:      45 * time.Second,
	LateAfter:  30 * time.Second,
	ErrorRatio: 0.05,
	MinRequest: 20,
}

// Status is the classifier's answer for one region at one moment, with the
// evidence behind it.
type Status struct {
	Region        string        `json:"region"`
	At            time.Duration `json:"-"`
	Verdict       Verdict       `json:"verdict"`
	TelemetryOnly Verdict       `json:"telemetry_only"`
	Path          string        `json:"path"` // fresh or stale
	Where         string        `json:"where,omitempty"`
	Reasons       []string      `json:"reasons"`
	DataLagS      float64       `json:"data_lag_s"`   // -1: never
	CanaryLagS    float64       `json:"canary_lag_s"` // -1: never
	ProbeOK       *bool         `json:"probe_ok"`     // nil: no fresh probe
	EdgeTotal     *int          `json:"edge_total"`   // nil: no fresh edge count
	EdgeErrors    int           `json:"edge_errors"`
	CollectorSeen bool          `json:"collector_seen"`
	Queue         int           `json:"queue"`
	OldestS       float64       `json:"oldest_s"`
}

type region struct {
	maxSample   time.Duration
	haveSample  bool
	seen        map[time.Duration]bool
	accepted    []Point // by sample time, duplicates removed
	sentAt      map[int]time.Duration
	markerSeen  map[int]bool
	canaryNew   time.Duration // newest send time among canaries seen in the pipeline
	haveCanary  bool
	probes      []Probe
	edge        *EdgeMinute
	stats       *CollectorStats
	duplicates  int
	late        int
	onTimeByMin map[int]int
	lateByMin   map[int]int
}

// Classifier keeps what has arrived per region and answers Evaluate.
type Classifier struct {
	L       Limits
	regions map[string]*region
}

// NewClassifier starts with no evidence.
func NewClassifier(l Limits) *Classifier {
	return &Classifier{L: l, regions: map[string]*region{}}
}

func (c *Classifier) r(name string) *region {
	r := c.regions[name]
	if r == nil {
		r = &region{
			seen: map[time.Duration]bool{}, sentAt: map[int]time.Duration{}, markerSeen: map[int]bool{},
			onTimeByMin: map[int]int{}, lateByMin: map[int]int{},
		}
		c.regions[name] = r
	}
	return r
}

// AddPoint records a point from the backend. A repeated sample time is a
// replay and is ignored. An old sample fills in history but never makes the
// region look fresher: freshness is the newest sample time, not the newest
// arrival.
func (c *Classifier) AddPoint(p Point) {
	r := c.r(p.Region)
	if r.seen[p.SampleTime] {
		r.duplicates++
		return
	}
	r.seen[p.SampleTime] = true
	i, _ := slices.BinarySearchFunc(r.accepted, p.SampleTime, func(a Point, t time.Duration) int { return cmpDur(a.SampleTime, t) })
	r.accepted = slices.Insert(r.accepted, i, p)
	if !r.haveSample || p.SampleTime > r.maxSample {
		r.maxSample, r.haveSample = p.SampleTime, true
	}
	minute := int(p.SampleTime / time.Minute)
	if p.SampleTime%time.Minute == 0 { // a sample at :00 covers the previous 10 s
		minute--
	}
	if p.Arrival-p.SampleTime > c.L.LateAfter {
		r.late++
		r.lateByMin[minute]++
	} else {
		r.onTimeByMin[minute]++
	}
	for _, id := range p.Canaries {
		r.markerSeen[id] = true
		c.noteCanary(r, id)
	}
}

func (c *Classifier) noteCanary(r *region, id int) {
	sent, ok := r.sentAt[id]
	if !ok || !r.markerSeen[id] {
		return
	}
	if !r.haveCanary || sent > r.canaryNew {
		r.canaryNew, r.haveCanary = sent, true
	}
}

// AddProbe records a canary result from the prober.
func (c *Classifier) AddProbe(p Probe) {
	r := c.r(p.Region)
	r.sentAt[p.ID] = p.SentAt
	r.probes = append(r.probes, p)
	if len(r.probes) > 4 {
		r.probes = r.probes[1:]
	}
	c.noteCanary(r, p.ID)
}

// AddEdge records an edge minute. An older minute than the one held is
// ignored.
func (c *Classifier) AddEdge(e EdgeMinute) {
	r := c.r(e.Region)
	if r.edge == nil || e.Start > r.edge.Start {
		r.edge = &e
	}
}

// AddStats records a read of the collector's own metrics.
func (c *Classifier) AddStats(s CollectorStats) {
	r := c.r(s.Region)
	r.stats = &s
}

// Evaluate says what the evidence in one region supports at now.
func (c *Classifier) Evaluate(name string, now time.Duration) Status {
	r, L := c.r(name), c.L
	st := Status{Region: name, At: now, DataLagS: -1, CanaryLagS: -1}

	dataFresh := r.haveSample && now-r.maxSample <= L.Data
	if r.haveSample {
		st.DataLagS = (now - r.maxSample).Seconds()
	}
	canaryFresh := r.haveCanary && now-r.canaryNew <= L.Canary
	if r.haveCanary {
		st.CanaryLagS = (now - r.canaryNew).Seconds()
	}
	pathFresh := dataFresh || canaryFresh
	st.Path = "stale"
	if pathFresh {
		st.Path = "fresh"
	}

	var last *Probe
	failedInARow := 0
	if n := len(r.probes); n > 0 && now-r.probes[n-1].Arrival <= L.Probe {
		last = &r.probes[n-1]
		ok := last.OK
		st.ProbeOK = &ok
		for i := n - 1; i >= 0 && !r.probes[i].OK; i-- {
			failedInARow++
		}
	}
	var edge *EdgeMinute
	if r.edge != nil && now-r.edge.Arrival <= L.Edge {
		edge = r.edge
		total := edge.Total
		st.EdgeTotal, st.EdgeErrors = &total, edge.Errors
	}
	if r.stats != nil && now-r.stats.At <= L.Stats {
		st.CollectorSeen = true
		st.Queue, st.OldestS = r.stats.Queue, r.stats.Oldest.Seconds()
	}

	edgeRatio := 0.0
	if edge != nil && edge.Total > 0 {
		edgeRatio = float64(edge.Errors) / float64(edge.Total)
	}
	telReq, telErr := c.window(r, 2*time.Minute)
	telRatio := 0.0
	if telReq > 0 {
		telRatio = float64(telErr) / float64(telReq)
	}

	// Telemetry alone, read carefully: no fresh data means unknown.
	switch {
	case !dataFresh:
		st.TelemetryOnly = Unknown
	case telReq >= L.MinRequest && telRatio >= L.ErrorRatio:
		st.TelemetryOnly = Failing
	default:
		st.TelemetryOnly = Healthy
	}

	probeFailing := last != nil && !last.OK && (failedInARow >= 2 || (edge != nil && edgeRatio >= 0.5))
	probeOK := last != nil && last.OK
	// An edge minute describes the minute before it was reported. Newer
	// evidence wins: a canary that succeeded after that minute ended outweighs
	// its failures, and requests sampled after it ended outweigh its zero.
	edgeEnd := time.Duration(-1)
	if edge != nil {
		edgeEnd = edge.Start + time.Minute
	}
	edgeFailing := edge != nil && edge.Total >= L.MinRequest && edgeRatio >= L.ErrorRatio &&
		!(probeOK && last.SentAt >= edgeEnd)
	requestsSinceEdge := edge != nil && c.requestsAfter(r, edgeEnd) > 0
	switch {
	case probeFailing:
		st.Verdict, st.Where = Down, "service"
		st.Reasons = append(st.Reasons, fmt.Sprintf("the canary failed %d time(s) in a row", failedInARow))
		if edge != nil {
			st.Reasons = append(st.Reasons, fmt.Sprintf("the edge saw %d of %d requests fail", edge.Errors, edge.Total))
		}
	case edgeFailing:
		st.Verdict = Failing
		st.Reasons = append(st.Reasons, fmt.Sprintf("the edge saw %d of %d requests fail", edge.Errors, edge.Total))
	case pathFresh && telReq >= L.MinRequest && telRatio >= L.ErrorRatio:
		st.Verdict = Failing
		st.Reasons = append(st.Reasons, fmt.Sprintf("telemetry shows %d of %d requests failing", telErr, telReq))
	case pathFresh:
		idle := (edge != nil && edge.Total == 0 && !requestsSinceEdge) || (edge == nil && telReq == 0)
		if idle {
			st.Verdict = Idle
			st.Reasons = append(st.Reasons, "no requests at the edge, and the canary's marker came through the pipeline")
		} else {
			st.Verdict = Healthy
			st.Reasons = append(st.Reasons, "fresh telemetry with few errors")
		}
	case probeOK || (edge != nil && edge.Total > 0 && edgeRatio < L.ErrorRatio):
		st.Verdict = TelemetryStale
		st.Where = c.where(st)
		if probeOK {
			st.Reasons = append(st.Reasons, "the canary reached the service, but its marker never came through the pipeline")
		}
		if edge != nil && edge.Total > 0 && edgeRatio < L.ErrorRatio {
			st.Reasons = append(st.Reasons, fmt.Sprintf("the edge served %d requests in its last minute, %d failed", edge.Total, edge.Errors))
		}
	default:
		st.Verdict = Unknown
		st.Where = c.where(st)
		st.Reasons = append(st.Reasons, "no fresh telemetry, canary or edge count: nothing can show what the service is doing")
	}
	if !pathFresh {
		st.Reasons = append(st.Reasons, c.staleReason(r, now))
	}
	return st
}

func (c *Classifier) where(st Status) string {
	switch {
	case !st.CollectorSeen:
		return "collector unreachable"
	case st.Queue > 0:
		// The collector holds samples the backend hasn't got: the break is
		// after the collector.
		return "collector to backend"
	default:
		return "service to collector"
	}
}

func (c *Classifier) staleReason(r *region, now time.Duration) string {
	s := "no sample newer than "
	if !r.haveSample {
		return "no telemetry received yet"
	}
	s += fmt.Sprintf("%.0f s", (now - r.maxSample).Seconds())
	if r.stats != nil && now-r.stats.At <= c.L.Stats {
		s += fmt.Sprintf("; collector queue %d exports, oldest %.0f s, %d dropped", r.stats.Queue, r.stats.Oldest.Seconds(), r.stats.Dropped)
	} else {
		s += "; the collector's own metrics can't be read"
	}
	return s
}

// requestsAfter counts requests in points sampled after t.
func (c *Classifier) requestsAfter(r *region, t time.Duration) int {
	n := 0
	for i := len(r.accepted) - 1; i >= 0 && r.accepted[i].SampleTime > t; i-- {
		n += r.accepted[i].Requests
	}
	return n
}

// window sums requests and errors over the newest d of sample time.
func (c *Classifier) window(r *region, d time.Duration) (req, errs int) {
	if !r.haveSample {
		return 0, 0
	}
	for i := len(r.accepted) - 1; i >= 0 && r.accepted[i].SampleTime > r.maxSample-d; i-- {
		req += r.accepted[i].Requests
		errs += r.accepted[i].Errors
	}
	return req, errs
}

// MinuteData is what the backend holds for one minute of one region, as the
// status page shows it after recovery: on time, filled in late, or missing.
type MinuteData struct {
	OnTime int `json:"on_time"`
	Late   int `json:"late"`
}

// Minutes returns per-minute counts of points that arrived on time and late.
func (c *Classifier) Minutes(name string, n int) []MinuteData {
	r := c.r(name)
	out := make([]MinuteData, n)
	for m := range out {
		out[m] = MinuteData{OnTime: r.onTimeByMin[m], Late: r.lateByMin[m]}
	}
	return out
}

// Duplicates is how many replayed points were ignored in a region.
func (c *Classifier) Duplicates(name string) int { return c.r(name).duplicates }

func cmpDur(a, b time.Duration) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
