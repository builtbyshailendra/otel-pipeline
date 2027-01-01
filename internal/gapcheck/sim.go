package gapcheck

import (
	"math/rand/v2"
	"slices"
	"time"
)

// The pipeline the simulation models, per region. It runs on a virtual clock
// in 1-second steps, so a 40-minute run takes milliseconds and repeats
// exactly.
const (
	ExportEvery  = 10 * time.Second // SDK periodic reader
	SDKGiveUp    = 60 * time.Second // OTLP exporter retry limit (max elapsed time)
	QueueSize    = 60               // collector sending queue, in exports (10 minutes)
	DrainPerTick = 20               // exports the collector sends per second when the backend is reachable
	CanaryEvery  = 30 * time.Second
	StatsEvery   = 15 * time.Second
	EdgeDelay    = 5 * time.Second // an edge minute is reported this long after it ends
	Rate         = 20              // client requests per second
	ErrorRate    = 0.01
)

type export struct {
	sample   time.Duration
	requests int
	errors   int
	canaries []int
}

type regionSim struct {
	name     string
	win      export
	sdk      []export // waiting to reach the collector
	queue    []export // in the collector, waiting for the backend
	dropped  int      // exports the collector refused, queue full
	edgeTot  int
	edgeErr  int
	canaryID int
	// ground truth bookkeeping
	produced  map[time.Duration]bool
	delivered map[time.Duration]time.Duration // sample -> first arrival
	sentAll   map[time.Duration]export
}

// event is something reaching the monitor at a given time.
type event struct {
	at    time.Duration
	point *Point
	probe *Probe
	edge  *EdgeMinute
	stats *CollectorStats
}

// Links says which connections work in a region at a moment.
type Links struct {
	ServiceUp         bool
	Traffic           bool
	SDKToCollector    bool
	ExporterToBackend bool
	MonitorToRegion   bool // prober, edge reports
	MonitorToColl     bool // the monitor reads the collector's own metrics
}

func linksFor(t Truth, f Fault) Links {
	l := Links{ServiceUp: t.ServiceUp, Traffic: t.Traffic, SDKToCollector: true, ExporterToBackend: true,
		MonitorToRegion: t.MonitorsOK, MonitorToColl: t.CollectorSeen}
	switch f {
	case ExporterPaused, MonitorsLost:
		l.ExporterToBackend = false
	case CollectorDisconnected:
		l.SDKToCollector = false
	}
	return l
}

// TruthAt is the truth in a region at t for a scenario.
func TruthAt(s Scenario, region string, t time.Duration) (Truth, Fault) {
	if region == s.Region && t >= FaultStart && t < FaultEnd {
		return TruthDuring(s.Fault), s.Fault
	}
	return TruthDuring(NoFault), NoFault
}

// Tick is one second of a run as the report needs it.
type Tick struct {
	At       time.Duration
	Expected map[string]Verdict
	Careful  map[string]Status
	Naive    map[string]Verdict // no data counts as healthy
	NaiveAge map[string]Verdict // as Naive, but stale by newest arrival
	Queue    map[string]int
}

// Run plays one scenario and calls each with every second's answers.
func Run(s Scenario, seed uint64, each func(Tick)) *Outcome {
	rng := rand.New(rand.NewPCG(seed, 2027))
	sims := map[string]*regionSim{}
	for _, r := range Regions {
		sims[r] = &regionSim{name: r, produced: map[time.Duration]bool{}, delivered: map[time.Duration]time.Duration{}, sentAll: map[time.Duration]export{}}
	}
	cl := NewClassifier(DefaultLimits)
	nv := newNaive()
	var pending []event
	deliver := func(e event) { pending = append(pending, e) }

	for t := time.Duration(0); t < RunLength; t += time.Second {
		for _, name := range Regions {
			rs := sims[name]
			truth, fault := TruthAt(s, name, t)
			l := linksFor(truth, fault)

			// Clients call the service; the edge counts every call.
			if l.Traffic {
				n := Rate - 3 + rng.IntN(7)
				e := 0
				for range n {
					if rng.Float64() < ErrorRate {
						e++
					}
				}
				rs.edgeTot += n
				if l.ServiceUp {
					rs.win.requests += n
					rs.win.errors += e
					rs.edgeErr += e
				} else {
					rs.edgeErr += n // refused
				}
			}
			// The canary, from outside the region.
			if t%CanaryEvery == 0 && l.MonitorToRegion {
				rs.canaryID++
				id := rs.canaryID
				if l.ServiceUp {
					rs.win.canaries = append(rs.win.canaries, id)
				}
				deliver(event{at: t + time.Second, probe: &Probe{Region: name, ID: id, SentAt: t, Arrival: t + time.Second, OK: l.ServiceUp}})
			}
			// The SDK closes an export every 10 s; a stopped process loses
			// its window and its retry buffer.
			if !l.ServiceUp {
				rs.win, rs.sdk = export{}, nil
			} else if (t+time.Second)%ExportEvery == 0 {
				rs.win.sample = t + time.Second
				if rs.win.requests > 0 || len(rs.win.canaries) > 0 {
					rs.sdk = append(rs.sdk, rs.win)
					rs.produced[rs.win.sample] = true
				}
				rs.win = export{}
			}
			// SDK to collector, with retries until the exporter gives up.
			if l.SDKToCollector {
				for _, x := range rs.sdk {
					if len(rs.queue) >= QueueSize {
						rs.dropped++
						continue
					}
					rs.queue = append(rs.queue, x)
				}
				rs.sdk = nil
			} else {
				rs.sdk = slices.DeleteFunc(rs.sdk, func(x export) bool { return t-x.sample >= SDKGiveUp })
			}
			// Collector to backend.
			if l.ExporterToBackend {
				n := min(DrainPerTick, len(rs.queue))
				for _, x := range rs.queue[:n] {
					arrive := t + time.Second
					if _, ok := rs.delivered[x.sample]; !ok {
						rs.delivered[x.sample] = arrive
					}
					rs.sentAll[x.sample] = x
					deliver(event{at: arrive, point: &Point{Region: name, SampleTime: x.sample, Arrival: arrive,
						Requests: x.requests, Errors: x.errors, Canaries: x.canaries}})
				}
				rs.queue = rs.queue[n:]
			}
			// The collector's own metrics, read by the monitor.
			if t%StatsEvery == 0 && l.MonitorToColl {
				st := CollectorStats{Region: name, At: t, Queue: len(rs.queue), Dropped: rs.dropped}
				if len(rs.queue) > 0 {
					st.Oldest = t - rs.queue[0].sample
				}
				deliver(event{at: t, stats: &st})
			}
			// The edge reports each minute when it ends.
			if (t+time.Second)%time.Minute == 0 {
				start := t + time.Second - time.Minute
				if l.MonitorToRegion {
					deliver(event{at: t + EdgeDelay, edge: &EdgeMinute{Region: name, Start: start, Arrival: t + EdgeDelay, Total: rs.edgeTot, Errors: rs.edgeErr}})
				}
				rs.edgeTot, rs.edgeErr = 0, 0
			}
			// A replayed old success reaches the backend.
			if name == s.Region && s.ReplayAt > 0 && t == s.ReplayAt {
				if x, ok := rs.sentAll[s.ReplayOf]; ok {
					deliver(event{at: t, point: &Point{Region: name, SampleTime: x.sample, Arrival: t,
						Requests: x.requests, Errors: x.errors, Canaries: x.canaries}})
				}
			}
		}

		// Deliver what is due, then ask every view.
		slices.SortStableFunc(pending, func(a, b event) int { return cmpDur(a.at, b.at) })
		i := 0
		for ; i < len(pending) && pending[i].at <= t; i++ {
			e := pending[i]
			switch {
			case e.point != nil:
				cl.AddPoint(*e.point)
				nv.add(*e.point)
			case e.probe != nil:
				cl.AddProbe(*e.probe)
			case e.edge != nil:
				cl.AddEdge(*e.edge)
			case e.stats != nil:
				cl.AddStats(*e.stats)
			}
		}
		pending = pending[i:]

		tick := Tick{At: t, Expected: map[string]Verdict{}, Careful: map[string]Status{}, Naive: map[string]Verdict{}, NaiveAge: map[string]Verdict{}, Queue: map[string]int{}}
		for _, name := range Regions {
			truth, _ := TruthAt(s, name, t)
			tick.Expected[name] = Expected(truth)
			tick.Careful[name] = cl.Evaluate(name, t)
			tick.Naive[name], tick.NaiveAge[name] = nv.evaluate(name, t)
			tick.Queue[name] = len(sims[name].queue)
		}
		each(tick)
	}

	out := &Outcome{Minutes: map[string][]MinuteData{}, Pipeline: map[string]PipelineCount{}, Ignored: map[string]int{}}
	for _, name := range Regions {
		rs := sims[name]
		out.Minutes[name] = cl.Minutes(name, int(RunLength/time.Minute))
		out.Ignored[name] = cl.Duplicates(name)
		var pc PipelineCount
		for sample := range rs.produced {
			at, ok := rs.delivered[sample]
			switch {
			case !ok:
				pc.Lost++
			case at-sample > DefaultLimits.LateAfter:
				pc.Late++
			default:
				pc.OnTime++
			}
		}
		pc.DroppedAtCollector = rs.dropped
		out.Pipeline[name] = pc
	}
	return out
}

// Outcome is what a run leaves behind besides its ticks.
type Outcome struct {
	Minutes  map[string][]MinuteData
	Pipeline map[string]PipelineCount
	Ignored  map[string]int // replayed points the classifier ignored
}

// PipelineCount is the ground truth about exports produced in a run.
type PipelineCount struct {
	OnTime             int `json:"on_time"`
	Late               int `json:"recovered_late"`
	Lost               int `json:"lost"`
	DroppedAtCollector int `json:"dropped_at_collector"`
}

// naive is the usual dashboard: error ratio over the last 5 minutes of what
// arrived, where no data raises no alert. NaiveAge adds a staleness check on
// the newest arrival, which a replay resets.
type naive struct {
	arrivals map[string][]Point
}

func newNaive() *naive { return &naive{arrivals: map[string][]Point{}} }

func (n *naive) add(p Point) { n.arrivals[p.Region] = append(n.arrivals[p.Region], p) }

func (n *naive) evaluate(region string, now time.Duration) (Verdict, Verdict) {
	ps := n.arrivals[region]
	req, errs := 0, 0
	for i := len(ps) - 1; i >= 0 && ps[i].Arrival > now-5*time.Minute; i-- {
		req += ps[i].Requests
		errs += ps[i].Errors
	}
	v := Healthy
	if req >= DefaultLimits.MinRequest && float64(errs)/float64(req) >= DefaultLimits.ErrorRatio {
		v = Failing
	}
	age := v
	if len(ps) == 0 || now-ps[len(ps)-1].Arrival > 2*time.Minute {
		age = Unknown
	}
	return v, age
}
