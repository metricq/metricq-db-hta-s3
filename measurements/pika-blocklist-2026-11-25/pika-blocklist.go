//go:build ignore

// The MetricQ availability check of pika-server's post-processing
// (MetricqBlockList.build in src/post_processing/job_energy.py) against a
// running database. Pika sends one AGGREGATE request (no interval_max) per
// node power metric over the same fixed two-second window
// (metricq.json "checkclient", 1729851998..1729852000), with a 20 s client
// timeout and no retry. Partitions are checked one after the other; within a
// partition all requests are sent at once (asyncio.gather). A node whose
// request times out is blocked for the run.
//
// Here the partitions become groups of load metrics (default: pika's six
// metricq partitions in partition.json order, 1102 nodes). Request i uses
// load.hta-s3.m(i mod 1000); requests beyond the 1000 metrics reuse a metric
// with the window shifted back one day per round, so no request repeats
// another. Like pika's Python client, a request that is not answered within
// -timeout counts as a timeout, but its message stays in the queue (no TTL
// below -ttl) and the time of the late reply is recorded as well.
//
// A probe sends a small interactive query (one-hour AGGREGATE_TIMELINE of a
// random metric, 1000 intervals) every second, from 10 s before the first
// group to 10 s after the last reply. The database counters are fetched
// right before the first group and right after the last reply.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	metricq "github.com/metricq/metricq-go"
)

type result struct {
	group      string
	metric     string
	sent, done time.Duration // since t0; done is the reply, also when late
	db         time.Duration
	count      uint64 // aggregate count
	timeout    bool   // no reply within -timeout (pika blocks the node)
	err        string
}

type group struct {
	name string
	n    int
}

func parseGroups(s string) []group {
	var gs []group
	for _, part := range strings.Split(s, ",") {
		name, num, ok := strings.Cut(part, ":")
		n, err := strconv.Atoi(num)
		if !ok || err != nil || n < 1 {
			panic(fmt.Sprintf("bad group %q (want name:count)", part))
		}
		gs = append(gs, group{name, n})
	}
	return gs
}

var counterRE = regexp.MustCompile(`^metricq_db_(store_requests_total\{kind="(data|index)",op="range"|query_requests_total|query_errors_total)[{,} ]`)

func snapshot(url, path string) map[string]float64 {
	resp, err := http.Get(url)
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		panic(err)
	}
	if path != "" {
		if err := os.WriteFile(path, body, 0o644); err != nil {
			panic(err)
		}
	}
	m := map[string]float64{}
	for _, line := range strings.Split(string(body), "\n") {
		sub := counterRE.FindStringSubmatch(line)
		if sub == nil {
			continue
		}
		key := sub[1]
		if sub[2] != "" {
			key = "store_range_" + sub[2]
		} else {
			key = strings.TrimSuffix(key, "_total")
		}
		f := strings.Fields(line)
		v, _ := strconv.ParseFloat(f[len(f)-1], 64)
		m[key] += v
	}
	return m
}

func main() {
	groupsFlag := flag.String("groups", "alpha:39,barnard:720,capella:154,capella-interactive:2,julia:1,romeo:186",
		"name:count,... checked one after the other, all requests of a group at once (pika: metricq partitions of partition.json)")
	scale := flag.Float64("scale", 1, "multiply every group size (rounded, at least 1)")
	inflight := flag.Int("max-inflight", 0, "cap on concurrent requests within a group (0: all at once, as asyncio.gather)")
	startFlag := flag.String("start", "2026-10-13T10:26:38Z", "window start (RFC 3339; pika: 1729851998 = 2024-10-25T10:26:38Z)")
	span := flag.Duration("span", 2*time.Second, "window length (pika: 2 s)")
	timeout := flag.Duration("timeout", 20*time.Second, "client timeout per request (pika: 20 s)")
	ttl := flag.Duration("ttl", 10*time.Minute, "how long a request may stay in the queue (message TTL); pika sets none")
	metricsURL := flag.String("metrics-url", "http://127.0.0.1:9092/metrics", "database Prometheus endpoint")
	snap := flag.String("snap", "", "path prefix for the counter snapshots (<prefix>-before.txt, -after.txt)")
	out := flag.String("out", "", "CSV of the check requests")
	probeOut := flag.String("probe-out", "", "CSV of the probe queries")
	flag.Parse()

	start, err := time.Parse(time.RFC3339, *startFlag)
	if err != nil {
		panic(err)
	}
	groups := parseGroups(*groupsFlag)
	total := 0
	for i := range groups {
		groups[i].n = max(1, int(float64(groups[i].n)**scale+0.5))
		total += groups[i].n
	}

	agent, _ := metricq.NewAgent("pika-blocklist-probe", "amqp://admin:admin@localhost")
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
				res := result{group: "probe", metric: name, sent: time.Since(t0)}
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
					res.count = uint64(len(resp.GetAggregate()))
				}
				mu.Lock()
				probes = append(probes, res)
				mu.Unlock()
			}()
		}
	}()

	// Baseline of the probe before the check.
	time.Sleep(10 * time.Second)
	before := snapshot(*metricsURL, map[bool]string{true: "", false: *snap + "-before.txt"}[*snap == ""])
	burstStart := time.Since(t0)
	results := make([]result, 0, total)
	var groupWall []time.Duration
	idx := 0
	for _, g := range groups {
		gStart := time.Since(t0)
		rs := make([]result, g.n)
		var sem chan struct{}
		if *inflight > 0 {
			sem = make(chan struct{}, *inflight)
		}
		var wg sync.WaitGroup
		for j := 0; j < g.n; j++ {
			i := idx + j
			wg.Add(1)
			go func(j, i int) {
				defer wg.Done()
				if sem != nil {
					sem <- struct{}{}
					defer func() { <-sem }()
				}
				name := fmt.Sprintf("load.hta-s3.m%04d", i%1000)
				s := start.Add(-time.Duration(i/1000) * 24 * time.Hour)
				res := result{group: g.name, metric: name, sent: time.Since(t0)}
				type reply struct {
					resp *metricq.HistoryResponse
					dur  time.Duration
					err  error
				}
				ch := make(chan reply, 1)
				go func() {
					qctx, cancel := context.WithTimeout(ctx, *ttl)
					resp, dur, err := h.Request(qctx, name, s, s.Add(*span), 0, metricq.HistoryRequest_AGGREGATE)
					cancel()
					ch <- reply{resp, dur, err}
				}()
				var rep reply
				select {
				case rep = <-ch:
				case <-time.After(*timeout):
					// pika gives up here and blocks the node; keep waiting
					// for the late reply to see how long the queue really was.
					res.timeout = true
					rep = <-ch
				}
				res.done, res.db = time.Since(t0), rep.dur
				err := rep.err
				if err == nil && rep.resp.GetError() != "" {
					err = fmt.Errorf("%s", rep.resp.GetError())
				}
				if err == nil && len(rep.resp.GetAggregate()) != 1 {
					err = fmt.Errorf("%d aggregates, expected 1", len(rep.resp.GetAggregate()))
				}
				if err != nil {
					res.err = err.Error()
				} else {
					res.count = rep.resp.GetAggregate()[0].GetCount()
				}
				rs[j] = res
			}(j, i)
		}
		wg.Wait()
		idx += g.n
		groupWall = append(groupWall, time.Since(t0)-gStart)
		results = append(results, rs...)
	}
	burstEnd := time.Since(t0)
	after := snapshot(*metricsURL, map[bool]string{true: "", false: *snap + "-after.txt"}[*snap == ""])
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
		fmt.Fprintln(f, "group,metric,sent_s,done_s,latency_ms,db_ms,count,timeout,error")
		for _, r := range rs {
			fmt.Fprintf(f, "%s,%s,%.3f,%.3f,%.1f,%.1f,%d,%t,%q\n", r.group, r.metric, r.sent.Seconds(), r.done.Seconds(), (r.done - r.sent).Seconds()*1000, r.db.Seconds()*1000, r.count, r.timeout, r.err)
		}
	}
	write(*out, results)
	sort.Slice(probes, func(i, j int) bool { return probes[i].sent < probes[j].sent })
	write(*probeOut, probes)

	pct := func(v []float64, p float64) float64 {
		if len(v) == 0 {
			return 0
		}
		sort.Float64s(v)
		return v[min(len(v)-1, int(p*float64(len(v))))]
	}
	var lat, db []float64
	errs, timeouts := 0, 0
	counts := map[uint64]int{}
	for _, r := range results {
		if r.timeout {
			timeouts++
		}
		if r.err != "" {
			errs++
			continue
		}
		lat = append(lat, (r.done - r.sent).Seconds()*1000)
		db = append(db, r.db.Seconds()*1000)
		counts[r.count]++
	}
	fmt.Printf("check %s+%s: %d requests in %d groups, %d errors, %d client timeouts (>%s), aggregate counts %v, wall %.2f s\n",
		start.Format(time.RFC3339), *span, total, len(groups), errs, timeouts, *timeout, counts, (burstEnd - burstStart).Seconds())
	for i, g := range groups {
		fmt.Printf("  group %s: %d requests, %.2f s\n", g.name, g.n, groupWall[i].Seconds())
	}
	fmt.Printf("  latency ms: p50 %.0f p90 %.0f max %.0f; db ms: p50 %.1f p90 %.1f max %.1f; db sum %.1f s\n",
		pct(lat, .5), pct(lat, .9), pct(lat, 1), pct(db, .5), pct(db, .9), pct(db, 1), func() float64 {
			s := 0.0
			for _, d := range db {
				s += d
			}
			return s / 1000
		}())
	var pb, pd []float64
	perrs := 0
	for _, p := range probes {
		l := (p.done - p.sent).Seconds() * 1000
		if p.err != "" {
			perrs++
			continue
		}
		if p.sent < burstStart {
			pb = append(pb, l)
		} else if p.sent < burstEnd {
			pd = append(pd, l)
		}
	}
	fmt.Printf("  probe ms before: p50 %.0f max %.0f (%d); during: p50 %.0f p90 %.0f max %.0f (%d); probe errors %d\n",
		pct(pb, .5), pct(pb, 1), len(pb), pct(pd, .5), pct(pd, .9), pct(pd, 1), len(pd), perrs)
	keys := []string{"store_range_data", "store_range_index", "query_requests", "query_errors"}
	fmt.Print("  counters (delta):")
	for _, k := range keys {
		fmt.Printf(" %s %.0f", k, after[k]-before[k])
	}
	fmt.Println()
}
