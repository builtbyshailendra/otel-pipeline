// Package gapcheck answers one on-call question: when a chart goes empty,
// did the service fail, did the traffic stop, or did the telemetry stop?
//
// The telemetry path (service SDK → collector → exporter → backend) stays as
// it is. Two observations are added outside that path: a canary probe that
// calls the service directly and also leaves a marker in the telemetry, and
// request counts taken at the edge (the load balancer) and reported through a
// separate channel. A classifier reads all three and says which story the
// evidence supports, or that it can't tell.
//
// This file holds the cases and what the classifier must conclude in each.
// It was written before the classifier.
package gapcheck

import "time"

// Verdict is what the status page says about one region.
type Verdict string

const (
	// Healthy: fresh evidence that requests are being served and few fail.
	Healthy Verdict = "healthy"
	// Idle: the telemetry path is proven to work (the canary's marker came
	// through it) and the edge saw no traffic. An empty chart is correct.
	Idle Verdict = "idle"
	// Failing: fresh evidence that too many requests fail.
	Failing Verdict = "failing"
	// Down: confirmed from outside the telemetry path: the canary can't reach
	// the service and the edge sees refused requests.
	Down Verdict = "down"
	// TelemetryStale: the telemetry stopped, and evidence from outside it
	// says the service is still serving. The charts are wrong, not the
	// service.
	TelemetryStale Verdict = "telemetry_stale"
	// Unknown: no fresh evidence either way. Never shown as healthy.
	Unknown Verdict = "unknown"
)

// Fault is what breaks, in one region, for part of a run.
type Fault string

const (
	NoFault Fault = "none"
	// ExporterPaused: the collector can't reach the backend. Its queue grows,
	// then overflows. The service and the collector are fine.
	ExporterPaused Fault = "exporter_paused"
	// ServiceStopped: the service process is down. Clients keep trying.
	ServiceStopped Fault = "service_stopped"
	// ZeroTraffic: nobody calls the service. Only the canary does.
	ZeroTraffic Fault = "zero_traffic"
	// CollectorDisconnected: the service can't reach the collector, and the
	// monitor can't read the collector's own metrics. Requests keep
	// succeeding. This is the demo.
	CollectorDisconnected Fault = "collector_disconnected"
	// MonitorsLost: the telemetry stops and both outside observations (canary
	// and edge counts) stop too. The service is in fact still serving, but
	// nothing can show it.
	MonitorsLost Fault = "monitors_lost"
)

// Scenario is one run: two regions, a fault in the first, and controls.
type Scenario struct {
	Name  string
	Story string
	Fault Fault
	// Region is where the fault happens. The other region must stay
	// independently classifiable.
	Region string
	// ReplayAt, if set, re-delivers to the backend a batch first sent at
	// ReplayOf: an old success arriving late. It must not make the region
	// look fresh.
	ReplayAt, ReplayOf time.Duration
	// During is what the faulty region's status must say once the fault has
	// had time to show.
	During Verdict
}

// Regions in every run.
var Regions = []string{"eu-west", "us-east"}

// The fault window and run length, the same in every scenario.
const (
	RunLength  = 40 * time.Minute
	FaultStart = 10 * time.Minute
	FaultEnd   = 25 * time.Minute
)

// Scenarios are the cases, in the order the report shows them.
var Scenarios = []Scenario{
	{
		Name:   "exporter_paused",
		Story:  "The collector can't reach the backend for 15 minutes. The service keeps serving.",
		Fault:  ExporterPaused,
		Region: "eu-west",
		During: TelemetryStale,
	},
	{
		Name:   "service_stopped",
		Story:  "The service stops for 15 minutes. Clients keep calling and get refused.",
		Fault:  ServiceStopped,
		Region: "eu-west",
		During: Down,
	},
	{
		Name:   "zero_traffic",
		Story:  "Nobody calls the service for 15 minutes. Only the canary does.",
		Fault:  ZeroTraffic,
		Region: "eu-west",
		During: Idle,
	},
	{
		Name:   "collector_disconnected",
		Story:  "The service can't reach the collector for 15 minutes while requests keep succeeding.",
		Fault:  CollectorDisconnected,
		Region: "eu-west",
		During: TelemetryStale,
	},
	{
		Name:   "monitors_lost",
		Story:  "The telemetry, the canary and the edge counts all go silent. The service is in fact fine.",
		Fault:  MonitorsLost,
		Region: "eu-west",
		During: Unknown,
	},
	{
		Name:     "old_success_replayed",
		Story:    "The exporter is paused, and 5 minutes in, a batch of successes from minute 5 is delivered again.",
		Fault:    ExporterPaused,
		Region:   "eu-west",
		ReplayAt: 15 * time.Minute,
		ReplayOf: 5 * time.Minute,
		During:   TelemetryStale,
	},
}

// Truth is what is actually happening in a region at one moment. The
// simulation knows it; the classifier never sees it.
type Truth struct {
	ServiceUp     bool
	Traffic       bool // clients are calling
	ErrorsHigh    bool
	TelemetryOK   bool // points leave the service and reach the backend
	MonitorsOK    bool // the canary and the edge counts reach the monitor
	CollectorSeen bool // the monitor can read the collector's own metrics
}

// Expected is the verdict the evidence can support, given the truth. It is
// the answer key: an honest classifier can't do better, and must not claim
// more.
func Expected(t Truth) Verdict {
	switch {
	case !t.MonitorsOK && !t.TelemetryOK:
		return Unknown
	case !t.ServiceUp:
		if t.MonitorsOK {
			return Down
		}
		return Unknown
	case t.ErrorsHigh:
		return Failing
	case !t.TelemetryOK:
		return TelemetryStale
	case !t.Traffic:
		return Idle
	default:
		return Healthy
	}
}

// TruthDuring is the truth in the faulty region while a fault lasts.
func TruthDuring(f Fault) Truth {
	t := Truth{ServiceUp: true, Traffic: true, TelemetryOK: true, MonitorsOK: true, CollectorSeen: true}
	switch f {
	case ExporterPaused:
		t.TelemetryOK = false
	case ServiceStopped:
		t.ServiceUp = false
		t.TelemetryOK = false
	case ZeroTraffic:
		t.Traffic = false
	case CollectorDisconnected:
		t.TelemetryOK = false
		t.CollectorSeen = false
	case MonitorsLost:
		t.TelemetryOK = false
		t.MonitorsOK = false
		t.CollectorSeen = false
	}
	return t
}
