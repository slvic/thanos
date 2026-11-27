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

// TestDedupRateAtRangeEnd: both HA replicas are alive up to the end of the range, as at every live query (the end
// is "now") and at the end of every query-frontend split. The replica with the later phase has one more sample
// before the end than the other one; that sample must not be appended when the other replica's data ends there,
// otherwise the last point of rate() gets a denser cadence and the replicas' value lag, and deviates by up to 25%
// (30s scrape, [1m]). The last step is on the range end, so the window sees the very last samples.
func TestDedupRateAtRangeEnd(t *testing.T) {
	t.Parallel()

	c := steadyCounter()
	engineOpts := promql.EngineOpts{Timeout: time.Minute, MaxSamples: math.MaxInt64}
	oracle := promql.NewEngine(engineOpts)
	engines := map[string]rangeQueryEngine{"prometheus": oracle, "thanos": engine.New(engine.Opts{Timeout: engineOpts.Timeout, MaxSamples: engineOpts.MaxSamples})}

	for _, tc := range []struct {
		name     string
		interval time.Duration
		phases   []time.Duration
	}{
		{name: "15s scrape", interval: 15 * time.Second, phases: []time.Duration{sec(1), sec(3), sec(5), sec(7), sec(9), sec(11), sec(13), sec(14)}},
		{name: "30s scrape", interval: 30 * time.Second, phases: []time.Duration{sec(1), sec(5), sec(10), sec(15), sec(20), sec(25), sec(29)}},
	} {
		for _, window := range []string{"1m", "2m"} {
			qs := fmt.Sprintf("rate(orders_total[%s])", window)
			for engineName, e := range engines {
				t.Run(fmt.Sprintf("%s/%s/engine=%s", tc.name, qs, engineName), func(t *testing.T) {
					worst, at := 0.0, ""
					for _, phase := range tc.phases {
						// The range ends at every phase of the scrape interval, the last step is on the end.
						for end := sec(600); end < sec(600)+tc.interval; end += tc.interval / 6 {
							a := haReplica{name: "a", smpls: scrape(end, tc.interval, 0, 0, c, nil, 0)}
							b := haReplica{name: "b", smpls: scrape(end, tc.interval, phase, phase/2, c, nil, 0)}
							from, to := time.Unix(0, 0).Add(end-sec(300)), time.Unix(0, 0).Add(end)
							// Either replica alone is a valid result; take the one the iterator follows at the end.
							refA := prometheusValues(t, oracle, a.smpls, qs, from, to, tc.interval)
							refB := prometheusValues(t, oracle, b.smpls, qs, from, to, tc.interval)
							got := rangeValues(t, e, haQueryable(t, []haReplica{a, b}, true, 0), qs, from, to, tc.interval)
							ts := to.UnixMilli()
							d := math.Min(math.Abs(got[ts]-refA[ts])/refA[ts], math.Abs(got[ts]-refB[ts])/refB[ts])
							if d > worst {
								worst, at = d, fmt.Sprintf("phase %v, end %v: got %v, replicas give %v and %v", phase, end, got[ts], refA[ts], refB[ts])
							}
						}
					}
					if worst > 0.01 {
						t.Errorf("worst deviation at the range end %.1f%%: %s", worst*100, at)
					}
				})
			}
		}
	}
}
