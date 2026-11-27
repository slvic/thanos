// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package query

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/gate"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/thanos-io/promql-engine/engine"

	"github.com/thanos-io/thanos/pkg/compact/downsample"
	"github.com/thanos-io/thanos/pkg/dedup"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
	"github.com/thanos-io/thanos/pkg/store/storepb"
)

// The scenarios below check the query path querier → dedup → PromQL on counters of HA replicas against an oracle:
// the same query on each replica's raw samples in plain Prometheus. With deduplication the result must stay within
// the corridor of the replicas' results; without it, a single replica must give exactly what Prometheus gives.

var scenarioLset = labels.FromStrings("__name__", "orders_total", "pod", "p")

// The counters of the scenarios start from counterBase and grow by counterPerSecond.
const (
	counterBase      = 175000
	counterPerSecond = 2
)

// tsdbSample implements chunks.Sample to feed downsample.DownsampleRaw.
type tsdbSample struct {
	t int64
	f float64
}

func (s tsdbSample) T() int64                    { return s.t }
func (tsdbSample) ST() int64                     { return 0 }
func (s tsdbSample) F() float64                  { return s.f }
func (tsdbSample) H() *histogram.Histogram       { return nil }
func (tsdbSample) FH() *histogram.FloatHistogram { return nil }
func (tsdbSample) Type() chunkenc.ValueType      { return chunkenc.ValFloat }
func (s tsdbSample) Copy() chunks.Sample         { return s }

// haReplica is one HA replica of a counter: its samples and where its chunks end.
type haReplica struct {
	name  string
	smpls []sample
	// cuts are chunk boundaries: a new chunk starts with the first sample at or after each cut.
	cuts []int64
	// resolution of aggregate (downsampled) chunks; 0 for raw chunks.
	resolution int64
}

func (r haReplica) segments() [][]sample {
	var res [][]sample
	var cur []sample
	ci := 0
	for _, s := range r.smpls {
		for ci < len(r.cuts) && s.t >= r.cuts[ci] {
			if len(cur) > 0 {
				res = append(res, cur)
				cur = nil
			}
			ci++
		}
		cur = append(cur, s)
	}
	if len(cur) > 0 {
		res = append(res, cur)
	}
	return res
}

func (r haReplica) aggrChunks(t testing.TB) []storepb.AggrChunk {
	var res []storepb.AggrChunk
	for _, seg := range r.segments() {
		if r.resolution == 0 {
			c := chunkenc.NewXORChunk()
			app, err := c.Appender()
			testutil.Ok(t, err)
			for _, s := range seg {
				app.Append(0, s.t, s.v)
			}
			res = append(res, storepb.AggrChunk{MinTime: seg[0].t, MaxTime: seg[len(seg)-1].t,
				Raw: &storepb.Chunk{Type: storepb.Chunk_XOR, Data: c.Bytes()}})
			continue
		}
		in := make([]chunks.Sample, 0, len(seg))
		for _, s := range seg {
			in = append(in, tsdbSample{t: s.t, f: s.v})
		}
		for _, m := range downsample.DownsampleRaw(downsample.SamplesFromTSDBSamples(in), r.resolution) {
			ac := m.Chunk.(*downsample.AggrChunk)
			out := storepb.AggrChunk{MinTime: m.MinTime, MaxTime: m.MaxTime}
			for at, dst := range map[downsample.AggrType]**storepb.Chunk{
				downsample.AggrCount: &out.Count, downsample.AggrSum: &out.Sum, downsample.AggrMin: &out.Min,
				downsample.AggrMax: &out.Max, downsample.AggrCounter: &out.Counter,
			} {
				c, err := ac.Get(at)
				testutil.Ok(t, err)
				*dst = &storepb.Chunk{Type: storepb.Chunk_XOR, Data: c.Bytes()}
			}
			res = append(res, out)
		}
	}
	return res
}

func aggrSeriesResponse(lset labels.Labels, chks []storepb.AggrChunk) *storepb.SeriesResponse {
	var s storepb.Series
	lset.Range(func(l labels.Label) {
		s.Labels = append(s.Labels, labelpb.ZLabel{Name: l.Name, Value: l.Value})
	})
	s.Chunks = chks
	return storepb.NewSeriesResponse(&s)
}

// haQueryable serves the replicas through the real querier, a querier per query as in production.
func haQueryable(t testing.TB, replicas []haReplica, deduplicate bool, maxResolution int64) storage.Queryable {
	return &mockedQueryable{Creator: func(mint, maxt int64) storage.Querier {
		var stores []storepb.StoreServer
		for _, r := range replicas {
			chks := r.aggrChunks(t)
			stores = append(stores, &testStoreServer{
				resps:                     []*storepb.SeriesResponse{aggrSeriesResponse(labels.NewBuilder(scenarioLset).Set("replica", r.name).Labels(), chks)},
				respsWithoutReplicaLabels: []*storepb.SeriesResponse{aggrSeriesResponse(scenarioLset, chks)},
			})
		}
		return newQuerier(log.NewNopLogger(), mint, maxt, dedup.AlgorithmPenalty, []string{"replica"}, nil,
			newProxyStore(stores...), deduplicate, maxResolution, true, false, gate.New(2), time.Minute, nil,
			NoopSeriesStatsReporter, 1)
	}}
}

func rangeValues(t testing.TB, e rangeQueryEngine, q storage.Queryable, qs string, start, end time.Time, step time.Duration) map[int64]float64 {
	qry, err := e.NewRangeQuery(context.Background(), q, promql.NewPrometheusQueryOpts(false, 0, nil), qs, start, end, step)
	testutil.Ok(t, err)
	res := qry.Exec(context.Background())
	testutil.Ok(t, res.Err)
	m, err := res.Matrix()
	testutil.Ok(t, err)
	testutil.Assert(t, len(m) <= 1, "expected at most one series, got %d", len(m))
	out := map[int64]float64{}
	for _, s := range m {
		for _, p := range s.Floats {
			out[p.T] = p.F
		}
	}
	return out
}

// prometheusValues is the oracle: the query over the raw samples in plain Prometheus storage and engine.
func prometheusValues(t testing.TB, e rangeQueryEngine, smpls []sample, qs string, start, end time.Time, step time.Duration) map[int64]float64 {
	st := teststorage.New(t)
	t.Cleanup(func() { testutil.Ok(t, st.Close()) })
	app := st.Appender(context.Background())
	for _, s := range smpls {
		_, err := app.Append(0, scenarioLset, s.t, s.v)
		testutil.Ok(t, err)
	}
	testutil.Ok(t, app.Commit())
	return rangeValues(t, e, st, qs, start, end, step)
}

// scrape returns samples of a replica scraping every interval from offset. The target answered the scrape
// delay earlier than the sample timestamp says (network, scrape latency), so the value is counter(t - delay).
// skip drops scrapes (a gap); stopAt, when set, ends the series with a stale marker.
func scrape(to, interval, offset, delay time.Duration, counter func(ms int64) float64, skip func(ms int64) bool, stopAt time.Duration) []sample {
	var res []sample
	for ts := offset; ts <= to; ts += interval {
		ms := ts.Milliseconds()
		if stopAt > 0 && ts >= stopAt {
			res = append(res, sample{t: ms, v: math.Float64frombits(value.StaleNaN)})
			break
		}
		if skip != nil && skip(ms) {
			continue
		}
		res = append(res, sample{t: ms, v: counter(ms - delay.Milliseconds())})
	}
	return res
}

// steadyCounter grows by counterPerSecond from counterBase, restarting from zero at each of resets (pod restarts).
func steadyCounter(resets ...time.Duration) func(ms int64) float64 {
	return func(ms int64) float64 {
		from, b := int64(0), float64(counterBase)
		for _, r := range resets {
			if ms >= r.Milliseconds() {
				from, b = r.Milliseconds(), 0
			}
		}
		return b + math.Floor(float64(ms-from)/1000*counterPerSecond)
	}
}

func sec(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

type counterScenario struct {
	name          string
	replicas      []haReplica
	end           time.Duration
	step          time.Duration
	queries       []string
	maxResolution int64
	// from is the first evaluated step; by default two steps after the data start.
	from time.Duration
	// hasResets: the counter restarts (a pod restart) within the data, see knownIssue.
	hasResets bool
	// Corridor around the replicas' results: relTol of the larger result plus what lagCounts (by how much the
	// replicas' counters may differ at the same moment) gives for the function and window, see queryTolerance.
	relTol, lagCounts float64
}

// queryTolerance is the absolute widening of the corridor for a query: the replicas' lag spread over the window for
// rate, the lag itself for increase, the lag over one scrape interval for irate; resets() must match exactly.
func queryTolerance(t testing.TB, qs string, lagCounts float64, interval time.Duration) (rel bool, abs float64) {
	m := regexp.MustCompile(`^(\w+)\(.*\[(\w+)\]\)$`).FindStringSubmatch(qs)
	testutil.Assert(t, m != nil, "unexpected query %q", qs)
	window, err := time.ParseDuration(m[2])
	testutil.Ok(t, err)
	switch m[1] {
	case "resets":
		return false, 0
	case "increase":
		return true, lagCounts
	case "irate":
		return true, lagCounts / interval.Seconds()
	default:
		return true, lagCounts / window.Seconds()
	}
}

func TestDedupCounterScenarios(t *testing.T) {
	t.Parallel()

	const interval = time.Second
	c := steadyCounter()
	cReset := steadyCounter(sec(300))
	cTwoResets := steadyCounter(sec(250), sec(500))

	scenarios := []counterScenario{
		{
			name: "replicas lag and their chunks interleave",
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), interval, 0, 0, c, nil, 0), cuts: []int64{120000, 240000, 360000, 480000}},
				{name: "b", smpls: scrape(sec(600), interval, sec(0.01), sec(0.5), c, nil, 0), cuts: []int64{119000, 239500, 360500, 479000}},
			},
		},
		{
			name: "pod restart: the counter resets inside chunks", hasResets: true,
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), interval, 0, 0, cReset, nil, 0), cuts: []int64{120000, 240000, 360000, 480000}},
				{name: "b", smpls: scrape(sec(600), interval, sec(0.4), sec(0.3), cReset, nil, 0), cuts: []int64{119000, 239500, 360500, 479000}},
			},
		},
		{
			name: "pod restart exactly at a chunk boundary between replicas", hasResets: true,
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), interval, 0, 0, cReset, nil, 0), cuts: []int64{300000}},
				{name: "b", smpls: scrape(sec(600), interval, sec(0.01), sec(0.5), cReset, nil, 0), cuts: []int64{299500}},
			},
		},
		{
			name: "two restarts and a gap in one replica", hasResets: true,
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), interval, 0, 0, cTwoResets, func(ms int64) bool { return ms > 200000 && ms < 320000 }, 0), cuts: []int64{150000, 400000}},
				{name: "b", smpls: scrape(sec(600), interval, sec(0.5), sec(0.2), cTwoResets, nil, 0), cuts: []int64{100000, 260000, 480000}},
			},
		},
		{
			name: "gap of two minutes in one replica",
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), interval, 0, 0, c, func(ms int64) bool { return ms > 200000 && ms < 320000 }, 0), cuts: []int64{150000, 400000}},
				{name: "b", smpls: scrape(sec(600), interval, sec(0.01), sec(0.5), c, nil, 0), cuts: []int64{100000, 260000, 480000}},
			},
		},
		{
			name: "one replica stops with a stale marker, the other goes on",
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), interval, 0, 0, c, nil, sec(300)), cuts: []int64{150000}},
				{name: "b", smpls: scrape(sec(600), interval, sec(0.01), sec(0.5), c, nil, 0), cuts: []int64{149000, 400000}},
			},
		},
		{
			name: "three replicas with different offsets, lags and chunks",
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), interval, 0, 0, c, nil, 0), cuts: []int64{120000, 240000, 360000, 480000}},
				{name: "b", smpls: scrape(sec(600), interval, sec(0.01), sec(0.5), c, nil, 0), cuts: []int64{119000, 239500, 360500, 479000}},
				{name: "c", smpls: scrape(sec(600), interval, sec(0.02), sec(1), c, nil, 0), cuts: []int64{118000, 241000, 359000, 481000}},
			},
		},
		{
			// Each switch to a lagging replica lifts it to the last value; lifts never go back, so frequent switches
			// between replicas that lag in turn could add up to a faster counter than the real one.
			name: "replicas lag in turn and gaps force switches every minute",
			replicas: []haReplica{
				{name: "a", smpls: scrape(sec(600), interval, 0, 0, c, func(ms int64) bool { return (ms/60000)%2 == 0 && ms%60000 > 50000 }, 0), cuts: []int64{300000}},
				{name: "b", smpls: scrape(sec(600), interval, sec(0.01), sec(1.5), c, func(ms int64) bool { return (ms/60000)%2 == 1 && ms%60000 > 50000 }, 0), cuts: []int64{299000}},
			},
			queries: []string{"increase(orders_total[5m])", "rate(orders_total[5m])"},
		},
	}
	for i := range scenarios {
		if scenarios[i].end == 0 {
			scenarios[i].end = sec(600)
		}
		if scenarios[i].step == 0 {
			scenarios[i].step = interval
		}
		if scenarios[i].queries == nil {
			scenarios[i].queries = []string{"rate(orders_total[4s])", "increase(orders_total[4s])", "irate(orders_total[4s])", "rate(orders_total[1m])", "resets(orders_total[1m])"}
		}
		if scenarios[i].relTol == 0 {
			scenarios[i].relTol = 0.05
		}
		if scenarios[i].lagCounts == 0 {
			// Replicas read the counter up to 1.5s apart: three counts at two per second, plus rounding.
			scenarios[i].lagCounts = 4
		}
	}

	// A replica gone for minutes at a usual 15s scrape (a Prometheus rollout) is TestDedupRateWhenReplicaIsGone.

	// Downsampled data: a day of 15s scrapes, 5m aggregates, chunk boundaries differ between replicas.
	cDay := steadyCounter(sec(13 * 3600))
	scenarios = append(scenarios, counterScenario{
		name: "downsampled 5m chunks of two replicas interleave",
		replicas: []haReplica{
			{name: "a", smpls: scrape(sec(24*3600), 15*time.Second, 0, 0, cDay, nil, 0), cuts: []int64{8 * 3600000, 16 * 3600000}, resolution: downsample.ResLevel1},
			{name: "b", smpls: scrape(sec(24*3600), 15*time.Second, sec(7), sec(1), cDay, nil, 0), cuts: []int64{8*3600000 - 300000, 16*3600000 + 300000}, resolution: downsample.ResLevel1},
		},
		end: sec(24 * 3600), step: 15 * time.Minute, maxResolution: downsample.ResLevel1, hasResets: true,
		// The first window would reach before the data start: extrapolation over 5m aggregates there is off by ~7%
		// by design (half of the average interval, which is 2.5m), the same with and without deduplication.
		from:    sec(3600 + 15*60),
		queries: []string{"rate(orders_total[1h])", "increase(orders_total[1h])"},
		relTol:  0.05, lagCounts: 4,
	})

	engineOpts := promql.EngineOpts{Timeout: time.Minute, MaxSamples: math.MaxInt64}
	oracle := promql.NewEngine(engineOpts)
	engines := map[string]rangeQueryEngine{
		"prometheus": oracle,
		"thanos":     engine.New(engine.Opts{Timeout: engineOpts.Timeout, MaxSamples: engineOpts.MaxSamples}),
	}
	for _, sc := range scenarios {
		start := time.Unix(0, 0).Add(sc.step * 2)
		if sc.from > 0 {
			start = time.Unix(0, 0).Add(sc.from)
		}
		end := time.Unix(0, 0).Add(sc.end)
		for _, qs := range sc.queries {
			var refs []map[int64]float64
			for _, r := range sc.replicas {
				refs = append(refs, prometheusValues(t, oracle, r.smpls, qs, start, end, sc.step))
			}
			for engineName, e := range engines {
				t.Run(fmt.Sprintf("%s/%s/engine=%s/dedup", sc.name, qs, engineName), func(t *testing.T) {
					if reason := knownIssue(sc, qs, true); reason != "" {
						t.Skip(reason)
					}
					got := rangeValues(t, e, haQueryable(t, sc.replicas, true, sc.maxResolution), qs, start, end, sc.step)
					rel, abs := queryTolerance(t, qs, sc.lagCounts, sc.step)
					relTol := sc.relTol
					if !rel {
						relTol = 0
					}
					checkCorridor(t, got, refs, relTol, abs)
				})
				// Without deduplication a single replica must give exactly what Prometheus gives.
				t.Run(fmt.Sprintf("%s/%s/engine=%s/single-replica", sc.name, qs, engineName), func(t *testing.T) {
					if reason := knownIssue(sc, qs, false); reason != "" {
						t.Skip(reason)
					}
					got := rangeValues(t, e, haQueryable(t, sc.replicas[:1], false, sc.maxResolution), qs, start, end, sc.step)
					tol := 1e-9
					if sc.maxResolution > 0 {
						tol = sc.relTol // Aggregates approximate raw samples.
					}
					checkCorridor(t, got, refs[:1], tol, 0)
				})
			}
		}
	}
}

// knownIssue returns why a check is skipped: Thanos differs from Prometheus there, and we keep it on purpose.
// Both come from counter totalization on the query path (downsample.ApplyCounterResetsIterator): it hides resets
// from PromQL. Downsampled blocks store totals irreversibly, so fixing it only for raw data would make the result
// depend on the resolution; and the counter adjustment at replica switches relies on totals (thanos-io/thanos#2401).
func knownIssue(sc counterScenario, qs string, deduplicate bool) string {
	if !sc.hasResets {
		return ""
	}
	fn := qs[:strings.Index(qs, "(")]
	switch {
	case fn == "resets":
		return "known: resets() is 0 through the querier, totals hide resets (thanos-io/thanos#3644)"
	case !deduplicate && (fn == "rate" || fn == "increase"):
		return "known: right after a reset Thanos extrapolates the window start, Prometheus stops at the counter's zero"
	}
	return ""
}

// checkCorridor reports every step where the result leaves [min(refs), max(refs)] widened by the tolerance, or
// where one of the sides has a value and the other does not. At most 5 points per check are listed.
func checkCorridor(t *testing.T, got map[int64]float64, refs []map[int64]float64, relTol, absTol float64) {
	t.Helper()
	ts := map[int64]struct{}{}
	for k := range got {
		ts[k] = struct{}{}
	}
	for _, r := range refs {
		for k := range r {
			ts[k] = struct{}{}
		}
	}
	keys := make([]int64, 0, len(ts))
	for k := range ts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	var bad []string
	worst := 0.0
	for _, k := range keys {
		lo, hi, n := math.Inf(1), math.Inf(-1), 0
		for _, r := range refs {
			if v, ok := r[k]; ok {
				lo, hi, n = math.Min(lo, v), math.Max(hi, v), n+1
			}
		}
		v, ok := got[k]
		switch {
		case n == 0:
			bad = append(bad, fmt.Sprintf("t=%ds: got %v, replicas have no value", k/1000, v))
		case !ok:
			bad = append(bad, fmt.Sprintf("t=%ds: no value, replicas give [%v, %v]", k/1000, lo, hi))
		default:
			tol := relTol*math.Max(math.Abs(lo), math.Abs(hi)) + absTol
			if v < lo-tol || v > hi+tol {
				bad = append(bad, fmt.Sprintf("t=%ds: got %v, replicas give [%v, %v]", k/1000, v, lo, hi))
				worst = math.Max(worst, math.Max(lo-v, v-hi))
			}
		}
	}
	if len(bad) > 0 {
		shown := bad
		if len(shown) > 5 {
			shown = shown[:5]
		}
		t.Errorf("%d of %d steps out of the corridor (worst miss %.4g): %v", len(bad), len(keys), worst, shown)
	}
}
