//go:build ignore

// Raw-data burst against a running database: one raw request per load metric
// for a whole day, all sent at once (a user exporting yesterday's raw data of
// 1000 metrics in parallel). A probe sends a small interactive query (one
// hour timeline of a random metric) every second meanwhile, to show how long
// other users wait behind the burst. Responses are counted and dropped.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"sort"
	"sync"
	"time"

	metricq "github.com/metricq/metricq-go"
)

type result struct {
	sent, done time.Duration // since burst start
	db         time.Duration
	points     int
	err        string
}

func main() {
	n := flag.Int("metrics", 1000, "load metrics to request")
	day := flag.String("day", "", "UTC day to request (YYYY-MM-DD; default yesterday)")
	kind := flag.String("type", "flex", "flex (FLEX_TIMELINE, interval_max 0: raw values) or timeline (AGGREGATE_TIMELINE, interval_max 1 ms: raw records as aggregates)")
	timeout := flag.Duration("timeout", 10*time.Minute, "client timeout per request (message TTL)")
	out := flag.String("out", "", "CSV of the burst requests")
	probeOut := flag.String("probe-out", "", "CSV of the probe queries")
	flag.Parse()
	start := time.Now().UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
	if *day != "" {
		var err error
		if start, err = time.Parse("2006-01-02", *day); err != nil {
			panic(err)
		}
	}
	end := start.Add(24 * time.Hour)
	typ, interval := metricq.HistoryRequest_FLEX_TIMELINE, time.Duration(0)
	if *kind == "timeline" {
		typ, interval = metricq.HistoryRequest_AGGREGATE_TIMELINE, time.Millisecond
	}

	agent, _ := metricq.NewAgent("raw-burst-probe", "amqp://admin:admin@localhost")
	ctx := context.Background()
	if err := agent.Connect(ctx); err != nil {
		panic(err)
	}
	defer agent.Close()
	h, err := metricq.NewHistoryClient(ctx, agent)
	if err != nil {
		panic(err)
	}
	defer h.Close()

	t0 := time.Now()
	stop := make(chan struct{})
	var probes []result
	var probeWG sync.WaitGroup
	probeWG.Add(1)
	go func() {
		defer probeWG.Done()
		r := rand.New(rand.NewPCG(7, 11))
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		var mu sync.Mutex
		var wg sync.WaitGroup
		for {
			select {
			case <-stop:
				wg.Wait()
				return
			case <-tick.C:
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				name := fmt.Sprintf("load.hta-s3.m%04d", r.IntN(1000))
				e := time.Now().Add(-5 * time.Minute)
				res := result{sent: time.Since(t0)}
				qctx, cancel := context.WithTimeout(ctx, 30*time.Second)
				resp, dur, err := h.Request(qctx, name, e.Add(-time.Hour), e, 3600*time.Millisecond, metricq.HistoryRequest_AGGREGATE_TIMELINE)
				cancel()
				res.done, res.db = time.Since(t0), dur
				if err == nil && resp.GetError() != "" {
					err = fmt.Errorf("%s", resp.GetError())
				}
				if err != nil {
					res.err = err.Error()
				} else {
					res.points = len(resp.GetAggregate())
				}
				mu.Lock()
				probes = append(probes, res)
				mu.Unlock()
			}()
		}
	}()

	// Baseline of the probe before the burst.
	time.Sleep(10 * time.Second)
	burstStart := time.Since(t0)
	results := make([]result, *n)
	var wg sync.WaitGroup
	for i := 0; i < *n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := fmt.Sprintf("load.hta-s3.m%04d", i)
			res := result{sent: time.Since(t0)}
			qctx, cancel := context.WithTimeout(ctx, *timeout)
			resp, dur, err := h.Request(qctx, name, start, end, interval, typ)
			cancel()
			res.done, res.db = time.Since(t0), dur
			if err == nil && resp.GetError() != "" {
				err = fmt.Errorf("%s", resp.GetError())
			}
			if err != nil {
				res.err = err.Error()
			} else {
				res.points = len(resp.GetValue()) + len(resp.GetAggregate())
			}
			results[i] = res
		}(i)
	}
	wg.Wait()
	burstEnd := time.Since(t0)
	time.Sleep(10 * time.Second)
	close(stop)
	probeWG.Wait()

	write := func(path string, rs []result) {
		if path == "" {
			return
		}
		f, err := os.Create(path)
		if err != nil {
			panic(err)
		}
		defer f.Close()
		fmt.Fprintln(f, "sent_s,done_s,latency_ms,db_ms,points,error")
		for _, r := range rs {
			fmt.Fprintf(f, "%.3f,%.3f,%.1f,%.1f,%d,%q\n", r.sent.Seconds(), r.done.Seconds(), (r.done - r.sent).Seconds()*1000, r.db.Seconds()*1000, r.points, r.err)
		}
	}
	write(*out, results)
	sort.Slice(probes, func(i, j int) bool { return probes[i].sent < probes[j].sent })
	write(*probeOut, probes)

	var lat, db []float64
	errs, points := 0, 0
	for _, r := range results {
		if r.err != "" {
			errs++
			continue
		}
		lat = append(lat, (r.done - r.sent).Seconds())
		db = append(db, r.db.Seconds()*1000)
		points += r.points
	}
	pct := func(v []float64, p float64) float64 {
		if len(v) == 0 {
			return 0
		}
		sort.Float64s(v)
		return v[min(len(v)-1, int(p*float64(len(v))))]
	}
	fmt.Printf("burst %s %s..%s: %d requests, %d errors, %d points, wall %.1f s\n", *kind, start.Format(time.RFC3339), end.Format(time.RFC3339), *n, errs, points, (burstEnd - burstStart).Seconds())
	fmt.Printf("  latency s: p50 %.1f p90 %.1f max %.1f; db ms: p50 %.0f p90 %.0f max %.0f\n", pct(lat, .5), pct(lat, .9), pct(lat, 1), pct(db, .5), pct(db, .9), pct(db, 1))
	var before, during []float64
	perrs := 0
	for _, p := range probes {
		l := (p.done - p.sent).Seconds() * 1000
		if p.err != "" {
			perrs++
			continue
		}
		if p.sent < burstStart {
			before = append(before, l)
		} else if p.sent < burstEnd {
			during = append(during, l)
		}
	}
	fmt.Printf("  probe ms before: p50 %.0f max %.0f (%d); during: p50 %.0f p90 %.0f max %.0f (%d); probe errors %d\n", pct(before, .5), pct(before, 1), len(before), pct(during, .5), pct(during, .9), pct(during, 1), len(during), perrs)
}
