// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package query

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/gate"
	"github.com/thanos-io/promql-engine/engine"

	"github.com/thanos-io/thanos/pkg/dedup"
	"github.com/thanos-io/thanos/pkg/store/storepb"
)

// counterReplica returns samples of one HA replica of a counter scraped every second. Replica "b" scrapes
// a few milliseconds after "a" but its value lags by one: its scrape was answered before the target
// incremented, while "a" got the response after. Both series are valid counters on their own.
func counterReplica(offsetMs int64, lag float64, from, to int) []sample {
	var res []sample
	for k := from; k <= to; k++ {
		res = append(res, sample{t: int64(k)*1000 + offsetMs, v: 175000 + float64(k) - lag})
	}
	return res
}

// dedupCounterStores returns two stores, one per replica, with chunk boundaries that differ by one sample,
// as they do between real Prometheus replicas.
func dedupCounterStores(t testing.TB) []storepb.StoreServer {
	lsetA := labels.FromStrings("__name__", "orders_total", "pod", "p", "replica", "a")
	lsetB := labels.FromStrings("__name__", "orders_total", "pod", "p", "replica", "b")
	lsetNoReplica := labels.FromStrings("__name__", "orders_total", "pod", "p")

	chunksA := [][]sample{counterReplica(0, 0, 0, 59), counterReplica(0, 0, 60, 119), counterReplica(0, 0, 120, 179)}
	chunksB := [][]sample{counterReplica(10, 1, 0, 58), counterReplica(10, 1, 59, 118), counterReplica(10, 1, 119, 179)}

	return []storepb.StoreServer{
		&testStoreServer{
			resps:                     []*storepb.SeriesResponse{storeSeriesResponse(t, lsetA, chunksA...)},
			respsWithoutReplicaLabels: []*storepb.SeriesResponse{storeSeriesResponse(t, lsetNoReplica, chunksA...)},
		},
		&testStoreServer{
			resps:                     []*storepb.SeriesResponse{storeSeriesResponse(t, lsetB, chunksB...)},
			respsWithoutReplicaLabels: []*storepb.SeriesResponse{storeSeriesResponse(t, lsetNoReplica, chunksB...)},
		},
	}
}

type rangeQueryEngine interface {
	NewRangeQuery(ctx context.Context, q storage.Queryable, opts promql.QueryOpts, qs string, start, end time.Time, step time.Duration) (promql.Query, error)
}

func TestDedupCounterAcrossReplicaChunks(t *testing.T) {
	t.Parallel()

	logger := log.NewNopLogger()
	timeout := 30 * time.Second
	engineOpts := promql.EngineOpts{Timeout: timeout, MaxSamples: math.MaxInt64}
	engines := map[string]rangeQueryEngine{
		"prometheus": promql.NewEngine(engineOpts),
		"thanos":     engine.New(engine.Opts{Timeout: engineOpts.Timeout, MaxSamples: engineOpts.MaxSamples}),
	}

	for engineName, e := range engines {
		for _, deduplicate := range []bool{false, true} {
			for _, fn := range []string{"rate", "increase", "irate", "delta"} {
				t.Run(fmt.Sprintf("engine=%s/dedup=%v/%s", engineName, deduplicate, fn), func(t *testing.T) {
					q := newQuerier(logger, 0, 180000, dedup.AlgorithmPenalty, []string{"replica"}, nil,
						newProxyStore(dedupCounterStores(t)...), deduplicate, 0, true, false, gate.New(2), timeout, nil,
						NoopSeriesStatsReporter, 1)
					t.Cleanup(func() { testutil.Ok(t, q.Close()) })

					qry, err := e.NewRangeQuery(context.Background(), &mockedQueryable{querier: q}, promql.NewPrometheusQueryOpts(false, 0, nil),
						fmt.Sprintf("%s(orders_total[4s])", fn), time.Unix(10, 0), time.Unix(170, 0), time.Second)
					testutil.Ok(t, err)
					res := qry.Exec(context.Background())
					testutil.Ok(t, res.Err)
					m, err := res.Matrix()
					testutil.Ok(t, err)

					// The counter grows by one per second in every replica: no window can see more than a few.
					for _, s := range m {
						for _, p := range s.Floats {
							if math.Abs(p.F) > 10 {
								t.Errorf("%s at t=%d: %v (series %s)", fn, p.T/1000, p.F, s.Metric)
							}
						}
					}
				})
			}
		}
	}
}
