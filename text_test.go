package promtable_test

import (
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/djylb/promtable"
)

const (
	requests    = "requests_total"
	duration    = "request_duration_seconds"
	remaining   = "lease_remaining_seconds"
	inFlight    = "in_flight"
	leaseLabel  = "lease"
	resultLabel = "result"
	workerLabel = "worker"
)

const (
	aggregated = "series_aggregated_total"
	dropped    = "series_dropped_total"
)

func newRegistry(t *testing.T, defs ...promtable.Def) *promtable.Registry {
	t.Helper()
	r, err := promtable.New(defs...)
	checkError(t, err, nil)
	return r
}

func dispositions(t *testing.T, r *promtable.Registry) {
	t.Helper()
	checkError(t, r.RegisterDispositionCounters(aggregated, "Redirected.", dropped, "Dropped."), nil)
}

func counter(t *testing.T, r *promtable.Registry, labels ...string) promtable.Counter {
	t.Helper()
	c, err := r.Counter(requests, labels...)
	checkError(t, err, nil)
	return c
}

func histogram(t *testing.T, r *promtable.Registry, labels ...string) promtable.Histogram {
	t.Helper()
	h, err := r.Histogram(duration, labels...)
	checkError(t, err, nil)
	return h
}

func checkError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

func text(t *testing.T, r *promtable.Registry) string {
	t.Helper()
	var b strings.Builder
	checkError(t, r.WriteText(&b), nil)
	return b.String()
}

func TestWriteText(t *testing.T) {
	r := newRegistry(t,
		promtable.Def{Name: requests, Help: "A backslash \\ and\na line break.", Kind: promtable.KindCounter, Labels: []string{workerLabel, resultLabel}},
		promtable.Def{Name: duration, Kind: promtable.KindHistogram, Labels: []string{workerLabel}, Buckets: []float64{0.005, 0.025, 600}},
		promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}},
		promtable.Def{Name: "idle", Kind: promtable.KindGauge},
	)
	dispositions(t, r)
	counter(t, r, "z", "ok").Add(5)
	counter(t, r, "a", "ok").Add(math.MaxUint64)
	h := histogram(t, r, "a")
	h.Observe(0.01)
	h.Observe(700)
	checkError(t, r.Collect(func(emit promtable.Emit) error {
		labels := []string{"b"}
		if err := emit(remaining, math.Inf(1), labels...); err != nil {
			return err
		}
		labels[0] = "a\\\"\nb"
		return emit(remaining, -3, labels...)
	}), nil)

	const want = `# HELP requests_total A backslash \\ and\na line break.
# TYPE requests_total counter
requests_total{worker="a",result="ok"} 18446744073709551615
requests_total{worker="z",result="ok"} 5
# TYPE request_duration_seconds histogram
request_duration_seconds_bucket{worker="a",le="0.005"} 0
request_duration_seconds_bucket{worker="a",le="0.025"} 1
request_duration_seconds_bucket{worker="a",le="600"} 1
request_duration_seconds_bucket{worker="a",le="+Inf"} 2
request_duration_seconds_sum{worker="a"} 700.01
request_duration_seconds_count{worker="a"} 2
# TYPE lease_remaining_seconds gauge
lease_remaining_seconds{lease="a\\\"\nb"} -3
lease_remaining_seconds{lease="b"} +Inf
# TYPE idle gauge
# HELP series_aggregated_total Redirected.
# TYPE series_aggregated_total counter
# HELP series_dropped_total Dropped.
# TYPE series_dropped_total counter
`
	if got := text(t, r); got != want {
		t.Errorf("exposition:\n%s\nwant:\n%s", got, want)
	}
}

func TestSeriesBudget(t *testing.T) {
	r := newRegistry(t,
		promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}, Budget: 3},
		promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}, Budget: 3},
		promtable.Def{Name: inFlight, Kind: promtable.KindGauge, Labels: []string{workerLabel}},
	)
	dispositions(t, r)
	a := counter(t, r, "retry")
	counter(t, r, "ok").Inc()
	counter(t, r, "extra-a").Inc()
	counter(t, r, "extra-b").Inc()
	a.Add(2)
	counter(t, r, "retry").Add(0)
	for i := range 5 {
		r.MustGauge(inFlight, strconv.Itoa(i)).Set(1)
	}
	checkError(t, r.Collect(func(emit promtable.Emit) error {
		for _, id := range []string{"a", "b", "c"} {
			if err := emit(remaining, 1, id); err != nil {
				return err
			}
		}
		return nil
	}), nil)
	got := text(t, r)
	for _, want := range []string{
		`requests_total{result="retry"} 2`,
		`requests_total{result="ok"} 1`,
		`requests_total{result="_other"} 2`,
		`lease_remaining_seconds{lease="a"} 1`,
		`lease_remaining_seconds{lease="b"} 1`,
		`in_flight{worker="4"} 1`,
		`series_aggregated_total{family="requests_total"} 2`,
		`series_aggregated_total{family="lease_remaining_seconds"} 0`,
		`series_dropped_total{family="requests_total"} 0`,
		`series_dropped_total{family="lease_remaining_seconds"} 1`,
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, "extra-") || strings.Contains(got, `{lease="c"}`) || strings.Contains(got, `family="in_flight"`) {
		t.Fatalf("admitted series beyond budget or counted an unbudgeted family:\n%s", got)
	}
}

func TestSetBudgets(t *testing.T) {
	r := newRegistry(t, promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}, Budget: 2},
		promtable.Def{Name: inFlight, Kind: promtable.KindGauge})
	dispositions(t, r)
	checkError(t, r.SetBudgets(map[string]int64{requests: 0}), promtable.ErrInvalidBudget)
	checkError(t, r.SetBudgets(map[string]int64{inFlight: 5}), promtable.ErrInvalidBudget)
	checkError(t, r.SetBudgets(map[string]int64{"missing": 5}), promtable.ErrInvalidBudget)
	checkError(t, r.SetBudgets(map[string]int64{requests: 2, dropped: 1}), promtable.ErrInvalidBudget)
	b := counter(t, r, "b")
	if counter(t, r, "b").Stale() || !counter(t, r, "c").Stale() {
		t.Error("Overflow does not tell the shared overflow series from a real one")
	}
	counter(t, r, "c").Inc() // over budget: redirected
	b.Inc()
	checkError(t, r.SetBudgets(map[string]int64{requests: 4}), nil)
	for _, v := range []string{"a", "d", "e"} {
		counter(t, r, v).Inc()
	}
	counter(t, r, "f").Inc() // over the larger budget: redirected
	got := text(t, r)
	for _, want := range []string{`requests_total{result="a"} 1`, `requests_total{result="b"} 1`, `requests_total{result="d"} 1`, `requests_total{result="_other"} 3`, `series_aggregated_total{family="requests_total"} 4`} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, `"e"`) {
		t.Errorf("series beyond budget:\n%s", got)
	}
	// Shrinking keeps the first labeled series in label order and the overflow series.
	checkError(t, r.SetBudgets(map[string]int64{requests: 2}), nil)
	b.Add(5) // retired handle discards
	got = text(t, r)
	for _, want := range []string{`requests_total{result="a"} 1`, `requests_total{result="_other"} 3`, `series_dropped_total{family="requests_total"} 3`} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, `"b"`) || strings.Contains(got, `"d"`) {
		t.Errorf("retired series still exposed:\n%s", got)
	}
	// Omitting the family returns it to the declared budget.
	checkError(t, r.SetBudgets(nil), nil)
	counter(t, r, "g").Inc()
	if got = text(t, r); strings.Contains(got, `"g"`) || !strings.Contains(got, `series_aggregated_total{family="requests_total"} 5`+"\n") {
		t.Errorf("declared budget not restored:\n%s", got)
	}
}

func TestRetiredHandlesCountDropped(t *testing.T) {
	r := newRegistry(t,
		promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}, Budget: 5},
		promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}, Budget: 5},
		promtable.Def{Name: duration, Kind: promtable.KindHistogram, Labels: []string{workerLabel}, Buckets: []float64{1}, Budget: 5},
	)
	dispositions(t, r)
	c := r.MustCounter(requests, "z")
	g := r.MustGauge(remaining, "z")
	h := r.MustHistogram(duration, "z")
	r.MustCounter(requests, "a")
	r.MustGauge(remaining, "a")
	r.MustHistogram(duration, "a")
	checkError(t, r.SetBudgets(map[string]int64{requests: 2, remaining: 2, duration: 2}), nil)
	c.Add(7)
	c.Inc()
	g.Set(9)
	g.Add(1)
	h.Observe(0.5)
	got := text(t, r)
	for _, want := range []string{
		`series_dropped_total{family="request_duration_seconds"} 2`,
		`series_dropped_total{family="lease_remaining_seconds"} 3`,
		`series_dropped_total{family="requests_total"} 3`,
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, `"z"`) {
		t.Errorf("retired series still exposed:\n%s", got)
	}
	r.Delete(requests, "a")
	c2 := r.MustCounter(requests, "q")
	r.Delete(requests, "q")
	c2.Inc() // an explicit Delete discards without counting
	if got = text(t, r); !strings.Contains(got, `series_dropped_total{family="requests_total"} 3`+"\n") {
		t.Errorf("deleted handle was counted:\n%s", got)
	}
}

func TestSingleBudgetKeepsOnlyOverflow(t *testing.T) {
	r := newRegistry(t, promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}, Budget: 1})
	dispositions(t, r)
	counter(t, r, "a").Inc()
	counter(t, r, "b").Inc()
	if got := text(t, r); !strings.Contains(got, `requests_total{result="_other"} 2`+"\n") || strings.Contains(got, `"a"`) || !strings.Contains(got, `series_aggregated_total{family="requests_total"} 2`+"\n") {
		t.Errorf("scrape:\n%s", got)
	}
}

func TestHandler(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	r := newRegistry(t,
		promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}},
		promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{workerLabel}},
	)
	checkError(t, r.Collect(leaseCollector(func() time.Time { return now }, now.Add(90*time.Second))), nil)
	checkError(t, r.Collect(func(emit promtable.Emit) error { return emit(requests, 2, "a") }), nil)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", r)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	got := w.Body.String()
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("status=%d header=%v body=%s", w.Code, w.Header(), got)
	}
	for _, want := range []string{`lease_remaining_seconds{lease="a"} 90`, `requests_total{worker="a"} 2`, "# TYPE lease_remaining_seconds gauge"} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	for _, route := range []struct {
		method string
		path   string
		status int
	}{
		{http.MethodGet, "/healthz", http.StatusNotFound},
		{http.MethodPost, "/metrics", http.StatusMethodNotAllowed},
	} {
		w = httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), route.method, route.path, nil))
		if w.Code != route.status {
			t.Errorf("%s %s = %d, want %d", route.method, route.path, w.Code, route.status)
		}
	}
}

func leaseCollector(now func() time.Time, expires time.Time) promtable.Collector {
	return func(emit promtable.Emit) error { return emit(remaining, expires.Sub(now()).Seconds(), "a") }
}

func TestConcurrentUpdatesAndScrapes(t *testing.T) {
	r := newRegistry(t,
		promtable.Def{Name: requests, Kind: promtable.KindCounter},
		promtable.Def{Name: duration, Kind: promtable.KindHistogram, Buckets: []float64{1}},
		promtable.Def{Name: inFlight, Kind: promtable.KindGauge},
	)
	c := counter(t, r)
	h := histogram(t, r)
	g := r.MustGauge(inFlight)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 3 {
		wg.Go(func() {
			<-start
			for range 30 {
				c.Inc()
				h.Observe(1)
				g.Add(1)
			}
		})
	}
	for range 2 {
		wg.Go(func() {
			<-start
			for range 15 {
				var b strings.Builder
				if err := r.WriteText(&b); err != nil {
					t.Error(err)
					return
				}
				checkHistogram(t, b.String())
			}
		})
	}
	close(start)
	wg.Wait()
	if got := text(t, r); !strings.Contains(got, "requests_total 90\n") ||
		!strings.Contains(got, "request_duration_seconds_count 90\n") || !strings.Contains(got, "in_flight 90\n") {
		t.Fatalf("final exposition:\n%s", got)
	}
}

func checkHistogram(t *testing.T, scrape string) {
	t.Helper()
	counts := make(map[string]string)
	for line := range strings.Lines(scrape) {
		if strings.HasPrefix(line, duration+"_") {
			name, value, _ := strings.Cut(strings.TrimSpace(line), " ")
			counts[name] = value
		}
	}
	count := counts[duration+"_count"]
	if count == "" || counts[duration+"_sum"] != count ||
		counts[duration+`_bucket{le="1"}`] != count || counts[duration+`_bucket{le="+Inf"}`] != count {
		t.Errorf("inconsistent histogram:\n%s", scrape)
	}
}

func TestRetireOrdersLabelsPerValue(t *testing.T) {
	r := newRegistry(t, promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{"a", "b"}, Budget: 3})
	dispositions(t, r)
	r.MustCounter(requests, "ab", "a").Inc()
	r.MustCounter(requests, "a", "z").Inc()
	checkError(t, r.SetBudgets(map[string]int64{requests: 2}), nil)
	got := text(t, r)
	if !strings.Contains(got, `requests_total{a="a",b="z"} 1`+"\n") || strings.Contains(got, `a="ab"`) {
		t.Errorf("retired the wrong series:\n%s", got)
	}
}

func TestFailedScrapeDoesNotCountDropped(t *testing.T) {
	r := newRegistry(t, promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}, Budget: 2})
	dispositions(t, r)
	fail := true
	checkError(t, r.Collect(func(emit promtable.Emit) error {
		for _, id := range []string{"a", "b", "c"} {
			if err := emit(remaining, 1, id); err != nil {
				return err
			}
		}
		if fail {
			return errFixture
		}
		return nil
	}), nil)
	var b strings.Builder
	checkError(t, r.WriteText(&b), errFixture)
	fail = false
	want := `series_dropped_total{family="lease_remaining_seconds"} 2` + "\n"
	if got := text(t, r); !strings.Contains(got, want) {
		t.Errorf("failed scrape was counted, want %q in\n%s", want, got)
	}
}

func TestStoredAndCollectedShareBudget(t *testing.T) {
	r := newRegistry(t, promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}, Budget: 3})
	dispositions(t, r)
	r.MustGauge(remaining, "s").Set(1)
	r.MustGauge(remaining, "t").Set(1)
	r.MustGauge(remaining, "u").Set(1) // over budget: the overflow series, not a labeled slot
	checkError(t, r.Collect(func(emit promtable.Emit) error {
		for _, id := range []string{"x", "y"} {
			if err := emit(remaining, 2, id); err != nil {
				return err
			}
		}
		return nil
	}), nil)
	got := text(t, r)
	for _, want := range []string{`{lease="s"} 1`, `{lease="t"} 1`, `{lease="_other"} 1`, `series_dropped_total{family="lease_remaining_seconds"} 2`} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, `{lease="x"}`) || strings.Contains(got, `{lease="y"}`) {
		t.Errorf("collector samples exceeded the shared budget:\n%s", got)
	}
}

func TestStaleHandles(t *testing.T) {
	r := newRegistry(t,
		promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}, Budget: 3},
		promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}, Budget: 3},
		promtable.Def{Name: duration, Kind: promtable.KindHistogram, Labels: []string{workerLabel}, Buckets: []float64{1}, Budget: 3},
	)
	dispositions(t, r)
	var zeroC promtable.Counter
	if !zeroC.Stale() {
		t.Error("zero handle is not stale")
	}
	c, g, h := r.MustCounter(requests, "z"), r.MustGauge(remaining, "z"), r.MustHistogram(duration, "z")
	r.MustCounter(requests, "a")
	r.MustGauge(remaining, "a")
	r.MustHistogram(duration, "a")
	if c.Stale() || g.Stale() || h.Stale() {
		t.Fatal("fresh handles are stale")
	}
	budgets := func(n int64) {
		checkError(t, r.SetBudgets(map[string]int64{requests: n, remaining: n, duration: n}), nil)
	}
	budgets(2)
	if !c.Stale() || !g.Stale() || !h.Stale() {
		t.Fatal("retired handles are not stale")
	}
	budgets(3)
	if !c.Stale() {
		t.Error("a retired handle recovered by itself")
	}
	c2, g2, h2 := r.MustCounter(requests, "z"), r.MustGauge(remaining, "z"), r.MustHistogram(duration, "z")
	if c2.Stale() || g2.Stale() || h2.Stale() {
		t.Fatal("handles looked up after growing are stale")
	}
	c2.Add(4)
	c.Add(100) // the retired handle still discards
	if got := text(t, r); !strings.Contains(got, `requests_total{result="z"} 4`+"\n") {
		t.Errorf("new series did not take over:\n%s", got)
	}
	// An overflow handle is stale; so is a handle after an explicit Delete.
	r.MustCounter(requests, "m")
	if !r.MustCounter(requests, "n").Stale() {
		t.Error("overflow handle is not stale")
	}
	del := r.MustCounter(requests, "a")
	r.Delete(requests, "a")
	if !del.Stale() {
		t.Error("deleted handle is not stale")
	}
}

func TestSetBudgetsRejectsDerivedNames(t *testing.T) {
	r := newRegistry(t, promtable.Def{Name: duration, Kind: promtable.KindHistogram, Labels: []string{workerLabel}, Buckets: []float64{1}, Budget: 2})
	for _, name := range []string{duration + "_bucket", duration + "_sum", duration + "_count"} {
		checkError(t, r.SetBudgets(map[string]int64{name: 3}), promtable.ErrInvalidBudget)
	}
	checkError(t, r.SetBudgets(map[string]int64{duration: 3}), nil)
}
