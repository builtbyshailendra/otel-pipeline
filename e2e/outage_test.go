package e2e

// The backend-outage check: internal/gapcheck simulates a collector whose
// backend stops answering. This test runs the real collector (built with the
// OpenTelemetry Collector Builder) against a small backend that the test can
// switch off, and checks the three things the simulation relies on:
//
//  1. The collector's own metrics show the sending queue growing while the
//     backend is away, so the status can say where the break is.
//  2. Exports held in the queue reach the backend after it returns with
//     their original sample times, so freshness by sample time stays right
//     while freshness by arrival is fooled for a moment.
//  3. When the queue is full, refused exports are counted, and the count
//     matches what the backend never got.
//
// It then feeds what really arrived into the classifier, with the limits
// scaled down to fit a 20-second run, and checks the verdicts.
//
//	go test ./e2e -run Outage -v   (needs collector/_build/otelcol-pipeline)

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/builtbyshailendra/otel-pipeline/internal/gapcheck"
)

const (
	tick       = 250 * time.Millisecond
	healthyFor = 3 * time.Second
	outageFor  = 8 * time.Second
	afterFor   = 4 * time.Second
	drainFor   = 3 * time.Second
)

// backend is a stand-in for the metrics backend. While down it answers 503,
// which the OTLP/HTTP exporter retries.
type backend struct {
	down     atomic.Bool
	mu       sync.Mutex
	arrivals []arrival
	refused  int
}

type arrival struct {
	Seq    int
	Sample time.Time
	At     time.Time
}

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if b.down.Load() {
		b.mu.Lock()
		b.refused++
		b.mu.Unlock()
		http.Error(w, "backend away", http.StatusServiceUnavailable)
		return
	}
	var doc struct {
		ResourceMetrics []struct {
			ScopeMetrics []struct {
				Metrics []struct {
					Sum struct {
						DataPoints []struct {
							TimeUnixNano string  `json:"timeUnixNano"`
							AsDouble     float64 `json:"asDouble"`
						} `json:"dataPoints"`
					} `json:"sum"`
				} `json:"metrics"`
			} `json:"scopeMetrics"`
		} `json:"resourceMetrics"`
	}
	if err := json.NewDecoder(r.Body).Decode(&doc); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	now := time.Now()
	b.mu.Lock()
	for _, rm := range doc.ResourceMetrics {
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				for _, dp := range m.Sum.DataPoints {
					ns, _ := strconv.ParseInt(dp.TimeUnixNano, 10, 64)
					b.arrivals = append(b.arrivals, arrival{Seq: int(dp.AsDouble), Sample: time.Unix(0, ns), At: now})
				}
			}
		}
	}
	b.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{}`))
}

// export is one OTLP/JSON metrics request carrying one data point: the
// requests the service handled in the last tick, tagged with its sequence
// number (which doubles as the canary ID).
func export(seq int, at time.Time) string {
	return fmt.Sprintf(`{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},`+
		`"scopeMetrics":[{"metrics":[{"name":"gapcheck.seq","sum":{"aggregationTemporality":1,"isMonotonic":false,`+
		`"dataPoints":[{"timeUnixNano":"%d","asDouble":%d}]}}]}]}]}`, at.UnixNano(), seq)
}

type scrapeRead struct {
	At      time.Time
	Queue   int
	Refused int // data points the exporter refused to queue, total
	Sent    int
}

// collectorNumbers reads the exporter's own metrics from the collector's
// Prometheus endpoint. Names differ slightly between versions, so match on
// the stable part and the exporter label.
func collectorNumbers(body string) (queue, refused, sent int, ok bool) {
	sc := bufio.NewScanner(strings.NewReader(body))
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") || !strings.Contains(line, `exporter="otlp_http/backend"`) {
			continue
		}
		f := strings.Fields(line)
		v, err := strconv.ParseFloat(f[len(f)-1], 64)
		if err != nil {
			continue
		}
		switch name := f[0][:strings.IndexAny(f[0]+"{", "{")]; {
		case strings.HasPrefix(name, "otelcol_exporter_queue_size"):
			queue, ok = int(v), true
		case strings.HasPrefix(name, "otelcol_exporter_enqueue_failed_metric_points"):
			refused = int(v)
		case strings.HasPrefix(name, "otelcol_exporter_sent_metric_points"):
			sent = int(v)
		}
	}
	return
}

type outageRun struct {
	QueueSize   int
	Start       time.Time
	OutageFrom  time.Time
	OutageTo    time.Time
	Sent        map[int]time.Time
	Arrivals    []arrival
	Reads       []scrapeRead
	Refused503  int
	CollectorUp bool
}

func runOutage(t *testing.T, queueSize int) outageRun {
	t.Helper()
	col := filepath.Join(root, "collector", "_build", exe("otelcol-pipeline"))
	if _, err := os.Stat(col); err != nil {
		t.Fatalf("collector binary missing; build it first: go tool builder --config collector/builder-config.yaml")
	}
	be := &backend{}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/metrics" {
			http.NotFound(w, r)
			return
		}
		be.ServeHTTP(w, r)
	})}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })

	out := t.TempDir()
	otlp, metrics := freePort(t), freePort(t)
	cmd := exec.Command(col,
		"--config=file:"+filepath.Join(root, "collector", "common.yaml"),
		"--config=file:"+filepath.Join(root, "collector", "outage.yaml"))
	cmd.Env = append(os.Environ(), fmt.Sprintf("OTLP_HTTP_PORT=%d", otlp), "OUT_DIR="+filepath.ToSlash(out),
		fmt.Sprintf("COLLECTOR_METRICS_PORT=%d", metrics),
		fmt.Sprintf("BACKEND_PORT=%d", l.Addr().(*net.TCPAddr).Port),
		fmt.Sprintf("QUEUE_SIZE=%d", queueSize))
	start(t, cmd, filepath.Join(out, "collector.log"))
	metricsURL := fmt.Sprintf("http://127.0.0.1:%d/metrics", metrics)
	waitHTTP(t, metricsURL)

	run := outageRun{QueueSize: queueSize, Sent: map[int]time.Time{}}
	client := &http.Client{Timeout: 2 * time.Second}
	read := func(now time.Time) {
		resp, err := client.Get(metricsURL)
		if err != nil {
			return
		}
		var sb strings.Builder
		_, _ = bufio.NewReader(resp.Body).WriteTo(&sb)
		resp.Body.Close()
		q, refused, sent, ok := collectorNumbers(sb.String())
		if ok {
			run.CollectorUp = true
			run.Reads = append(run.Reads, scrapeRead{At: now, Queue: q, Refused: refused, Sent: sent})
		}
	}

	run.Start = time.Now()
	run.OutageFrom = run.Start.Add(healthyFor)
	run.OutageTo = run.OutageFrom.Add(outageFor)
	stopSending := run.OutageTo.Add(afterFor)
	end := stopSending.Add(drainFor)
	seq := 0
	for now := time.Now(); now.Before(end); now = time.Now() {
		be.down.Store(!now.Before(run.OutageFrom) && now.Before(run.OutageTo))
		if now.Before(stopSending) {
			seq++
			resp, err := client.Post(fmt.Sprintf("http://127.0.0.1:%d/v1/metrics", otlp), "application/json",
				strings.NewReader(export(seq, now)))
			if err != nil {
				t.Fatalf("send %d: %v", seq, err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("collector answered %d to export %d", resp.StatusCode, seq)
			}
			run.Sent[seq] = now
		}
		read(now)
		time.Sleep(tick - time.Since(now))
	}
	be.mu.Lock()
	run.Arrivals = slices.Clone(be.arrivals)
	run.Refused503 = be.refused
	be.mu.Unlock()
	return run
}

// OutageResult is what one run showed, as written to results/outage.json.
type OutageResult struct {
	QueueSize           int     `json:"queue_size"`
	OutageS             float64 `json:"outage_s"`
	Sent                int     `json:"sent"`
	Received            int     `json:"received"`
	Duplicates          int     `json:"duplicates"`
	Lost                int     `json:"lost"`
	RefusedByCollector  int     `json:"refused_by_collector"`
	MaxQueue            int     `json:"max_queue"`
	QueueAfterDrain     int     `json:"queue_after_drain"`
	MaxLagHealthyS      float64 `json:"max_lag_healthy_s"`
	MaxLagReplayedS     float64 `json:"max_lag_replayed_s"`
	SampleTimesKept     bool    `json:"sample_times_kept"`
	ReplayInOrder       bool    `json:"replay_in_order"`
	ArrivalFooledS      float64 `json:"arrival_alert_fooled_s"`
	StatusDuringOutage  string  `json:"status_during_outage"`
	StatusWhere         string  `json:"status_where"`
	StatusSaidDown      bool    `json:"status_said_down"`
	StatusHealthyAgainS float64 `json:"status_healthy_again_s"`
}

// Scaled limits: the simulation exports every 10 s and calls data stale after
// 45 s; this run exports every 250 ms, so the same ratios give about 1 s.
var scaled = gapcheck.Limits{
	Data: 1200 * time.Millisecond, Canary: 2 * time.Second, Probe: 2 * time.Second,
	Edge: time.Minute, Stats: 1200 * time.Millisecond, LateAfter: 800 * time.Millisecond,
	ErrorRatio: 0.05, MinRequest: 20,
}

func measure(t *testing.T, run outageRun) OutageResult {
	t.Helper()
	d := func(x time.Time) time.Duration { return x.Sub(run.Start) }
	res := OutageResult{QueueSize: run.QueueSize, OutageS: outageFor.Seconds(), Sent: len(run.Sent),
		SampleTimesKept: true, ReplayInOrder: true}

	got := map[int]bool{}
	arrivals := slices.Clone(run.Arrivals)
	slices.SortStableFunc(arrivals, func(a, b arrival) int { return a.At.Compare(b.At) })
	lastSeq := 0
	for _, a := range arrivals {
		if got[a.Seq] {
			res.Duplicates++
			continue
		}
		got[a.Seq] = true
		if sent, ok := run.Sent[a.Seq]; !ok || !sent.Equal(a.Sample) {
			res.SampleTimesKept = false
		}
		if a.Seq < lastSeq {
			res.ReplayInOrder = false
		}
		lastSeq = a.Seq
		lag := a.At.Sub(a.Sample).Seconds()
		if a.Sample.Before(run.OutageFrom) {
			res.MaxLagHealthyS = max(res.MaxLagHealthyS, lag)
		} else {
			res.MaxLagReplayedS = max(res.MaxLagReplayedS, lag)
		}
	}
	res.Received = len(got)
	res.Lost = res.Sent - res.Received
	for _, r := range run.Reads {
		res.MaxQueue = max(res.MaxQueue, r.Queue)
		res.RefusedByCollector = max(res.RefusedByCollector, r.Refused)
	}
	if n := len(run.Reads); n > 0 {
		res.QueueAfterDrain = run.Reads[n-1].Queue
	}

	// Replay everything in the order it became known, and ask the classifier
	// and an alert on the age of the newest arrival at every tick.
	type event struct {
		at time.Duration
		fn func(*gapcheck.Classifier)
	}
	var events []event
	for seq, sent := range run.Sent {
		// The prober's own canary result: the service answered it at once.
		p := gapcheck.Probe{Region: "r1", ID: seq, SentAt: d(sent), Arrival: d(sent) + 10*time.Millisecond, OK: true}
		events = append(events, event{p.Arrival, func(c *gapcheck.Classifier) { c.AddProbe(p) }})
	}
	for _, a := range arrivals {
		p := gapcheck.Point{Region: "r1", SampleTime: d(a.Sample), Arrival: d(a.At), Requests: 1, Canaries: []int{a.Seq}}
		events = append(events, event{p.Arrival, func(c *gapcheck.Classifier) { c.AddPoint(p) }})
	}
	for _, r := range run.Reads {
		s := gapcheck.CollectorStats{Region: "r1", At: d(r.At), Queue: r.Queue, Dropped: r.Refused}
		events = append(events, event{s.At, func(c *gapcheck.Classifier) { c.AddStats(s) }})
	}
	slices.SortStableFunc(events, func(a, b event) int { return int(a.at - b.at) })

	c := gapcheck.NewClassifier(scaled)
	outFrom, outTo := d(run.OutageFrom), d(run.OutageTo)
	lastArrival := time.Duration(-1)
	counts := map[string]int{}
	healthyAgain := time.Duration(-1)
	i := 0
	for now := time.Duration(0); now <= d(run.OutageTo)+afterFor; now += 50 * time.Millisecond {
		for ; i < len(events) && events[i].at <= now; i++ {
			events[i].fn(c)
		}
		for _, a := range arrivals {
			if d(a.At) <= now {
				lastArrival = max(lastArrival, d(a.At))
			}
		}
		st := c.Evaluate("r1", now)
		if st.Verdict == gapcheck.Down {
			res.StatusSaidDown = true
		}
		// Well inside the outage, once the data limit has passed.
		if now >= outFrom+scaled.Data+time.Second && now < outTo {
			counts[string(st.Verdict)+" / "+st.Where]++
		}
		if now >= outTo && st.Verdict == gapcheck.Healthy && healthyAgain < 0 {
			healthyAgain = now
		}
		// The arrival alert says fresh if anything arrived within the limit,
		// whatever its sample time. Count the time it says fresh while the
		// newest sample really is older than the limit.
		arrivalFresh := lastArrival >= 0 && now-lastArrival <= scaled.Data
		if arrivalFresh && st.DataLagS > scaled.Data.Seconds() {
			res.ArrivalFooledS += 0.05
		}
	}
	best := 0
	for k, n := range counts {
		if n > best {
			best, res.StatusDuringOutage = n, k
		}
	}
	if v, w, ok := strings.Cut(res.StatusDuringOutage, " / "); ok {
		res.StatusDuringOutage, res.StatusWhere = v, w
	}
	if healthyAgain >= 0 {
		res.StatusHealthyAgainS = (healthyAgain - outTo).Seconds()
	} else {
		res.StatusHealthyAgainS = -1
	}
	res.ArrivalFooledS = float64(int(res.ArrivalFooledS*100+0.5)) / 100
	t.Logf("queue %d: sent %d, received %d, lost %d, duplicates %d, collector refused %d, max queue %d, queue after %d",
		res.QueueSize, res.Sent, res.Received, res.Lost, res.Duplicates, res.RefusedByCollector, res.MaxQueue, res.QueueAfterDrain)
	t.Logf("  lag healthy max %.2f s, replayed max %.2f s; sample times kept %v, in order %v; arrival alert fooled %.2f s",
		res.MaxLagHealthyS, res.MaxLagReplayedS, res.SampleTimesKept, res.ReplayInOrder, res.ArrivalFooledS)
	t.Logf("  status during outage: %s (%s), %v; healthy again %.2f s after the backend returned; ever said down: %v",
		res.StatusDuringOutage, res.StatusWhere, counts, res.StatusHealthyAgainS, res.StatusSaidDown)
	return res
}

func TestOutageAgainstTheRealCollector(t *testing.T) {
	big := measure(t, runOutage(t, 1000))
	small := measure(t, runOutage(t, 5))
	b, _ := json.MarshalIndent(map[string]any{
		"note":        "Real collector (OTLP/HTTP exporter, sending queue, retry) against a backend that answers 503 for 8 s. Exports every 250 ms.",
		"large_queue": big, "small_queue": small,
	}, "", " ")
	_ = os.MkdirAll(filepath.Join(root, "results"), 0o755)
	if err := os.WriteFile(filepath.Join(root, "results", "outage.json"), append(b, '\n'), 0o644); err != nil {
		t.Log(err)
	}

	// 1. The queue shows in the collector's own metrics, and drains.
	if big.MaxQueue == 0 {
		t.Errorf("the sending queue never showed anything waiting while the backend was away")
	}
	if big.QueueAfterDrain != 0 || small.QueueAfterDrain != 0 {
		t.Errorf("queue not empty after the drain: %d and %d", big.QueueAfterDrain, small.QueueAfterDrain)
	}
	// 2. A large enough queue loses nothing, and the replay keeps sample times.
	if big.Lost != 0 {
		t.Errorf("large queue lost %d of %d exports", big.Lost, big.Sent)
	}
	if !big.SampleTimesKept || !small.SampleTimesKept {
		t.Errorf("a replayed point arrived with a different sample time")
	}
	if big.MaxLagReplayedS < outageFor.Seconds()*0.75 {
		t.Errorf("replayed points arrived %.2f s after their sample; expected close to the %v outage", big.MaxLagReplayedS, outageFor)
	}
	// 3. A small queue refuses exports, counts them, and the count is the loss.
	if small.Lost == 0 || small.RefusedByCollector == 0 {
		t.Errorf("small queue: lost %d, refused %d; expected both above zero", small.Lost, small.RefusedByCollector)
	}
	if small.Lost != small.RefusedByCollector {
		t.Errorf("small queue: lost %d but the collector counted %d refused", small.Lost, small.RefusedByCollector)
	}
	// The classifier on real arrivals: stale telemetry after the collector,
	// never "down", healthy again once the replay lands.
	for _, r := range []OutageResult{big, small} {
		if r.StatusDuringOutage != string(gapcheck.TelemetryStale) || r.StatusWhere != "collector to backend" {
			t.Errorf("queue %d: status during the outage was %q at %q; want telemetry_stale at collector to backend",
				r.QueueSize, r.StatusDuringOutage, r.StatusWhere)
		}
		if r.StatusSaidDown {
			t.Errorf("queue %d: the status said down while the service was answering", r.QueueSize)
		}
		if r.StatusHealthyAgainS < 0 || r.StatusHealthyAgainS > 3 {
			t.Errorf("queue %d: status healthy again %.2f s after the backend returned", r.QueueSize, r.StatusHealthyAgainS)
		}
	}
}
