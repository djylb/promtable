package promtable_test

import (
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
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
	rejections  = "series_overflow_total"
	leaseLabel  = "lease"
	resultLabel = "result"
	workerLabel = "worker"
)

func newRegistry(t *testing.T, limit int64, defs ...promtable.Def) *promtable.Registry {
	t.Helper()
	r, err := promtable.New(promtable.Options{Limit: limit}, defs...)
	checkError(t, err, nil)
	return r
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
	r := newRegistry(t, 0,
		promtable.Def{Name: requests, Help: "A backslash \\ and\na line break.", Kind: promtable.KindCounter, Labels: []string{workerLabel, resultLabel}},
		promtable.Def{Name: duration, Kind: promtable.KindHistogram, Labels: []string{workerLabel}, Buckets: []float64{0.005, 0.025, 600}},
		promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}},
		promtable.Def{Name: "idle", Kind: promtable.KindGauge},
	)
	checkError(t, r.RegisterOverflowCounter(rejections, "Rejected sets."), nil)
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
# HELP series_overflow_total Rejected sets.
# TYPE series_overflow_total counter
series_overflow_total 0
`
	if got := text(t, r); got != want {
		t.Errorf("exposition:\n%s\nwant:\n%s", got, want)
	}
}

func TestSeriesBound(t *testing.T) {
	r := newRegistry(t, 2,
		promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}},
		promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}},
	)
	checkError(t, r.RegisterOverflowCounter(rejections, "Rejected sets."), nil)
	a := counter(t, r, "retry")
	counter(t, r, "ok").Inc()
	counter(t, r, "extra-a").Inc()
	counter(t, r, "extra-b").Inc()
	a.Add(2)
	counter(t, r, "retry").Add(0)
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
		`requests_total{result="_other"} 2`,
		"series_overflow_total 5",
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, "extra-") || strings.Contains(got, remaining+"{") {
		t.Fatalf("admitted series beyond limit:\n%s", got)
	}
	r.SetMax(4) // The two regular series and the retained overflow series take three slots.
	got = text(t, r)
	if !strings.Contains(got, `lease_remaining_seconds{lease="a"} 1`) || strings.Contains(got, `{lease="b"}`) || r.Overflow() != 7 {
		t.Fatalf("after increasing bound, overflow=%d:\n%s", r.Overflow(), got)
	}
	r.SetMax(1)
	a.Inc()
	if got = text(t, r); !strings.Contains(got, `requests_total{result="retry"} 3`) || r.Overflow() != 10 {
		t.Errorf("after lowering bound, overflow=%d:\n%s", r.Overflow(), got)
	}
	r.SetMax(-1)
	counter(t, r, "extra-a").Inc()
	if got = text(t, r); !strings.Contains(got, `requests_total{result="extra-a"} 1`) || r.Overflow() != 10 {
		t.Errorf("after removing bound, overflow=%d:\n%s", r.Overflow(), got)
	}
}

func TestHandler(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	r := newRegistry(t, 0,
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
	r := newRegistry(t, 0,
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
