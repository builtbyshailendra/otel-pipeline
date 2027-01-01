// gapcheck plays the empty-chart scenarios and writes what each status page
// said, second by second, with the answer key beside it.
//
//	go run ./cmd/gapcheck                  # print the summary table
//	go run ./cmd/gapcheck -write           # also write results/gapcheck.json and the demo page's data
//	go run ./cmd/gapcheck -check           # fail if the stored results differ from a fresh run
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/builtbyshailendra/otel-pipeline/internal/gapcheck"
)

const seed = 2027

type frame struct {
	T        float64                     `json:"t"`
	Expected map[string]gapcheck.Verdict `json:"expected"`
	Careful  map[string]gapcheck.Status  `json:"careful"`
	Naive    map[string]gapcheck.Verdict `json:"naive"`
	NaiveAge map[string]gapcheck.Verdict `json:"naive_with_age"`
}

type scenarioResult struct {
	Name     string                                 `json:"name"`
	Story    string                                 `json:"story"`
	Region   string                                 `json:"region"`
	During   gapcheck.Verdict                       `json:"during"`
	Measures map[string]map[string]gapcheck.Measure `json:"measures"`
	Pipeline map[string]gapcheck.PipelineCount      `json:"pipeline"`
	Minutes  map[string][]gapcheck.MinuteData       `json:"minutes"`
	Ignored  map[string]int                         `json:"replays_ignored"`
	Frames   []frame                                `json:"frames"`
}

type report struct {
	Note       string           `json:"note"`
	Seed       int              `json:"seed"`
	RunMinutes int              `json:"run_minutes"`
	FaultFrom  int              `json:"fault_from_minute"`
	FaultTo    int              `json:"fault_to_minute"`
	Regions    []string         `json:"regions"`
	Scenarios  []scenarioResult `json:"scenarios"`
}

func main() {
	write := flag.Bool("write", false, "write results/gapcheck.json and docs/gapcheck-data.js")
	check := flag.Bool("check", false, "fail if results/gapcheck.json differs from a fresh run")
	flag.Parse()

	rep := report{
		Note:       "Simulated on a virtual clock in 1-second steps; the demo page has a frame every 30 s. See internal/gapcheck.",
		Seed:       seed,
		RunMinutes: int(gapcheck.RunLength / time.Minute),
		FaultFrom:  int(gapcheck.FaultStart / time.Minute),
		FaultTo:    int(gapcheck.FaultEnd / time.Minute),
		Regions:    gapcheck.Regions,
	}
	for _, s := range gapcheck.Scenarios {
		mr := gapcheck.NewMeasurer(s)
		var frames []frame
		out := gapcheck.Run(s, seed, func(t gapcheck.Tick) {
			mr.Add(t)
			if t.At%(30*time.Second) == 0 {
				frames = append(frames, frame{T: t.At.Seconds(), Expected: t.Expected, Careful: t.Careful, Naive: t.Naive, NaiveAge: t.NaiveAge})
			}
		})
		rep.Scenarios = append(rep.Scenarios, scenarioResult{
			Name: s.Name, Story: s.Story, Region: s.Region, During: s.During,
			Measures: mr.Result(), Pipeline: out.Pipeline, Minutes: out.Minutes, Ignored: out.Ignored, Frames: frames,
		})
	}

	fmt.Printf("%-24s %-16s %10s %12s %14s %12s %8s %6s\n", "scenario", "must say", "careful", "naive", "arrival check", "recovered", "lost", "")
	for _, s := range rep.Scenarios {
		c, n, a := s.Measures["careful"][s.Region], s.Measures["naive"][s.Region], s.Measures["naive_with_age"][s.Region]
		p := s.Pipeline[s.Region]
		fmt.Printf("%-24s %-16s %8.0f s %10.0f s %12.0f s %12d %8d\n", s.Name, s.During, c.DetectionS, n.FalseHealthyS, a.FalseHealthyS, p.Late, p.Lost)
	}
	fmt.Println("careful: seconds until it says what it must. naive, arrival check: seconds of false healthy.")

	// The summary is stored in the repo; the demo page also gets the frames.
	demo, err := json.Marshal(rep)
	if err != nil {
		log.Fatal(err)
	}
	for i := range rep.Scenarios {
		rep.Scenarios[i].Frames = nil
	}
	js, err := json.MarshalIndent(rep, "", " ")
	if err != nil {
		log.Fatal(err)
	}
	js = append(js, '\n')
	if *check {
		old, err := os.ReadFile("results/gapcheck.json")
		if err != nil {
			log.Fatal(err)
		}
		if !bytes.Equal(old, js) {
			log.Fatal("results/gapcheck.json differs from a fresh run; run go run ./cmd/gapcheck -write")
		}
		fmt.Println("results/gapcheck.json matches a fresh run")
	}
	if *write {
		if err := os.WriteFile("results/gapcheck.json", js, 0o644); err != nil {
			log.Fatal(err)
		}
		page := append(append([]byte("window.GAPCHECK = "), demo...), ";\n"...)
		if err := os.WriteFile("docs/gapcheck-data.js", page, 0o644); err != nil {
			log.Fatal(err)
		}
	}
}
