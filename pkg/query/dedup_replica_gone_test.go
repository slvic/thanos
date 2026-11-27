// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package query

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/thanos-io/promql-engine/engine"
)

// TestDedupRateWhenReplicaIsGone: one HA replica goes away for three minutes, as Prometheus does during a rollout.
// rate() over the deduplicated series is compared with the surviving replica alone in plain Prometheus, for every
// phase shift between the replicas and every query start (the iterator follows a different replica depending on
// the start). The penalty used to drop the surviving replica's samples at the gap start. Worst deviation measured
// without backfillGaps → with it: 15s scrape [1m] 61% → 24%, [2m] 30% → 9%, [5m] 12% → 3%; 30s scrape [2m] 54% → 25%,
// [5m] 17% → 7%; 1s scrape [4s] 60% → 36%, [10s] 24% → 10%, [1m] 4% → 1.5%. What is left is PromQL extrapolation
// over few samples whose cadence changes at the switch. Limits sit just above the measured values with backfillGaps
// and far below the ones without it. The end of the range, where the replicas' data ends, is TestDedupRateAtRangeEnd.
func TestDedupRateWhenReplicaIsGone(t *testing.T) {
	t.Parallel()

	c := steadyCounter()
	engineOpts := promql.EngineOpts{Timeout: time.Minute, MaxSamples: math.MaxInt64}
	oracle := promql.NewEngine(engineOpts)
	engines := map[string]rangeQueryEngine{"prometheus": oracle, "thanos": engine.New(engine.Opts{Timeout: engineOpts.Timeout, MaxSamples: engineOpts.MaxSamples})}

	for _, tc := range []struct {
		name     string
		interval time.Duration
		phases   []time.Duration
		gapFrom  time.Duration
		gapTo    time.Duration
		end      time.Duration
		// Worst allowed relative deviation from the surviving replica, by window.
		limits map[string]float64
	}{
		{
			name: "15s scrape", interval: 15 * time.Second,
			phases:  []time.Duration{sec(1), sec(3), sec(5), sec(7), sec(9), sec(11), sec(13), sec(14)},
			gapFrom: sec(200), gapTo: sec(380), end: sec(800),
			limits: map[string]float64{"1m": 0.27, "2m": 0.11, "5m": 0.04},
		},
		{
			name: "30s scrape", interval: 30 * time.Second,
			phases:  []time.Duration{sec(1), sec(5), sec(10), sec(15), sec(20), sec(25), sec(29)},
			gapFrom: sec(400), gapTo: sec(760), end: sec(1600),
			// No [1m]: two samples per window, so any phase change leaves a window with one sample (no value) or
			// halves the sampled interval; and the chunk cuts right after the gap end chain the replicas' chunks into
			// one series (dedup.NewOverlapSplit), where the replicas' value lag shows up as a spike (47%, the same
			// without backfillGaps).
			limits: map[string]float64{"2m": 0.26, "5m": 0.07},
		},
		{
			name: "1s scrape (hires)", interval: time.Second,
			phases:  []time.Duration{sec(0.01), sec(0.1), sec(0.3), sec(0.5), sec(0.7), sec(0.9)},
			gapFrom: sec(200), gapTo: sec(380), end: sec(500),
			limits: map[string]float64{"4s": 0.40, "10s": 0.12, "1m": 0.02},
		},
	} {
		for window, limit := range tc.limits {
			wd, err := time.ParseDuration(window)
			if err != nil {
				t.Fatal(err)
			}
			qs := fmt.Sprintf("rate(orders_total[%s])", window)
			for engineName, e := range engines {
				t.Run(fmt.Sprintf("%s/%s/engine=%s", tc.name, qs, engineName), func(t *testing.T) {
					worst, at := 0.0, ""
					for _, phase := range tc.phases {
						skip := func(ms int64) bool { return ms > tc.gapFrom.Milliseconds() && ms < tc.gapTo.Milliseconds() }
						a := haReplica{name: "a", smpls: scrape(tc.end, tc.interval, 0, 0, c, skip, 0), cuts: []int64{tc.gapTo.Milliseconds() + 60000}}
						b := haReplica{name: "b", smpls: scrape(tc.end, tc.interval, phase, phase/2, c, nil, 0), cuts: []int64{tc.gapTo.Milliseconds() + 50000}}
						for start := 2 * tc.interval; start <= 6*tc.interval; start += tc.interval {
							from, end := time.Unix(0, 0).Add(start), time.Unix(0, 0).Add(tc.end)
							ref := prometheusValues(t, oracle, b.smpls, qs, from, end, tc.interval)
							got := rangeValues(t, e, haQueryable(t, []haReplica{a, b}, true, 0), qs, from, end, tc.interval)
							for ts, r := range ref {
								if ts < (wd + 2*tc.interval).Milliseconds() {
									continue // The window is not inside the data yet.
								}
								if d := math.Abs(got[ts]-r) / r; d > worst {
									worst, at = d, fmt.Sprintf("phase %v, start %v, t=%ds: got %v, replica gives %v", phase, start, ts/1000, got[ts], r)
								}
							}
						}
					}
					if worst > limit {
						t.Errorf("worst deviation %.1f%% exceeds %.0f%%: %s", worst*100, limit*100, at)
					}
				})
			}
		}
	}
}
