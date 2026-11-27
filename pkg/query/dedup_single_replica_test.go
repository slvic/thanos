// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package query

import (
	"fmt"
	"math"
	"regexp"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/thanos-io/promql-engine/engine"
)

// TestDedupSingleReplica: a series without an HA pair must give the same result with deduplication as without it.
// The dedup path differs in two places: chunks go through dedup.NewOverlapSplit and counter resets are not applied
// across chunk boundaries (a chunk may come from another replica, the querier cannot tell). The only allowed
// difference is a real reset that falls exactly on a chunk boundary: it loses the value the counter restarted from.
func TestDedupSingleReplica(t *testing.T) {
	t.Parallel()

	c := steadyCounter()
	cReset := steadyCounter(sec(300))
	// Restarts 0.6s before the chunk boundary at 300s: the first sample of the next chunk is 1, not 0.
	cResetAtBoundary := steadyCounter(sec(299.4))

	for _, tc := range []struct {
		name     string
		replicas []haReplica
		interval time.Duration
		// Allowed difference in counter counts (increase) between dedup on and off.
		allowedCounts float64
	}{
		{
			name:     "plain counter, 1s scrape",
			replicas: []haReplica{{name: "a", smpls: scrape(sec(600), time.Second, 0, 0, c, nil, 0), cuts: []int64{120000, 240000, 360000, 480000}}},
			interval: time.Second,
		},
		{
			name:     "plain counter, 15s scrape",
			replicas: []haReplica{{name: "a", smpls: scrape(sec(3600), 15*time.Second, 0, 0, c, nil, 0), cuts: []int64{1800000}}},
			interval: 15 * time.Second,
		},
		{
			name:     "gap: nothing to fill it with",
			replicas: []haReplica{{name: "a", smpls: scrape(sec(600), time.Second, 0, 0, c, func(ms int64) bool { return ms > 200000 && ms < 320000 }, 0), cuts: []int64{150000, 400000}}},
			interval: time.Second,
		},
		{
			name:     "counter reset inside a chunk",
			replicas: []haReplica{{name: "a", smpls: scrape(sec(600), time.Second, 0, 0, cReset, nil, 0), cuts: []int64{120000, 240000, 360000, 480000}}},
			interval: time.Second,
		},
		{
			name: "one replica served by two stores with overlapping chunks (sidecar and store gateway)",
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), time.Second, 0, 0, cReset, nil, 0), cuts: []int64{120000, 240000, 360000, 480000}},
				{name: "a", smpls: scrape(sec(600), time.Second, 0, 0, cReset, nil, 0), cuts: []int64{200000, 400000}},
			},
			interval: time.Second,
		},
		{
			name:          "counter reset exactly at a chunk boundary",
			replicas:      []haReplica{{name: "a", smpls: scrape(sec(600), time.Second, 0, 0, cResetAtBoundary, nil, 0), cuts: []int64{300000}}},
			interval:      time.Second,
			allowedCounts: 1, // The counter restarted from 1.
		},
	} {
		w := 4 * tc.interval
		queries := []string{
			fmt.Sprintf("rate(orders_total[%s])", w), fmt.Sprintf("increase(orders_total[%s])", w),
			fmt.Sprintf("irate(orders_total[%s])", w), fmt.Sprintf("rate(orders_total[%s])", 20*tc.interval),
			fmt.Sprintf("max_over_time(orders_total[%s])", w), "orders_total",
		}
		engineOpts := promql.EngineOpts{Timeout: time.Minute, MaxSamples: math.MaxInt64}
		engines := map[string]rangeQueryEngine{"prometheus": promql.NewEngine(engineOpts), "thanos": engine.New(engine.Opts{Timeout: engineOpts.Timeout, MaxSamples: engineOpts.MaxSamples})}
		for _, qs := range queries {
			for engineName, e := range engines {
				t.Run(fmt.Sprintf("%s/%s/engine=%s", tc.name, qs, engineName), func(t *testing.T) {
					start, end := time.Unix(0, 0).Add(2*tc.interval), time.Unix(0, 0).Add(sec(600))
					if tc.interval > time.Second {
						end = time.Unix(0, 0).Add(sec(3600))
					}
					want := rangeValues(t, e, haQueryable(t, tc.replicas, false, 0), qs, start, end, tc.interval)
					got := rangeValues(t, e, haQueryable(t, tc.replicas, true, 0), qs, start, end, tc.interval)
					checkCorridor(t, got, []map[int64]float64{want}, 1e-9, allowedDiff(qs, tc.allowedCounts, tc.interval))
				})
			}
		}
	}
}

// allowedDiff converts allowed counter counts into the query's units.
func allowedDiff(qs string, counts float64, interval time.Duration) float64 {
	m := regexp.MustCompile(`^(\w+)\(.*\[(\w+)\]\)$`).FindStringSubmatch(qs)
	if m == nil || counts == 0 {
		return 0
	}
	window, _ := time.ParseDuration(m[2])
	switch m[1] {
	case "increase":
		return counts * 4 / 3 // Extrapolation over the window stretches the difference too.
	case "rate":
		return counts * 4 / 3 / window.Seconds()
	case "irate":
		return counts / interval.Seconds()
	}
	return 0
}
