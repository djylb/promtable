package promtable_test

import (
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/djylb/promtable"
)

func TestRegistration(t *testing.T) {
	var r promtable.Registry
	if got := text(t, &r); got != "" {
		t.Errorf("zero registry: %q", got)
	}
	candidate := promtable.Def{Name: "candidate", Kind: promtable.KindGauge}
	const badName = "bad"
	for _, bad := range []promtable.Def{
		{Name: "5bad", Kind: promtable.KindGauge},
		{Name: badName, Help: "\xff", Kind: promtable.KindGauge},
		{Name: badName},
		{Name: badName, Kind: promtable.KindCounter, Buckets: []float64{1}},
		{Name: badName, Kind: promtable.KindGauge, Labels: []string{"a", "a"}},
		{Name: badName, Kind: promtable.KindGauge, Labels: []string{"invalid-name"}},
		{Name: badName, Kind: promtable.KindGauge, Labels: []string{"__name__"}},
		{Name: badName, Kind: promtable.KindHistogram, Labels: []string{"le"}},
		{Name: badName, Kind: promtable.KindHistogram, Buckets: []float64{1, 1}},
		{Name: badName, Kind: promtable.KindHistogram, Buckets: []float64{2, 1}},
		{Name: badName, Kind: promtable.KindHistogram, Buckets: []float64{math.Inf(1)}},
		{Name: badName, Kind: promtable.KindHistogram, Buckets: []float64{math.NaN()}},
	} {
		checkError(t, r.Register(candidate, bad), promtable.ErrInvalidDefinition)
	}
	checkError(t, r.Register(candidate, candidate), promtable.ErrDuplicateMetric)
	checkError(t, r.Register(candidate, promtable.Def{Name: "candidate_sum", Kind: promtable.KindHistogram}, promtable.Def{Name: "candidate_sum_bucket", Kind: promtable.KindCounter}), promtable.ErrDuplicateMetric)
	checkError(t, r.Register(promtable.Def{Name: "latency_count", Kind: promtable.KindCounter}), nil)
	checkError(t, r.Register(promtable.Def{Name: "latency", Kind: promtable.KindHistogram}), promtable.ErrDuplicateMetric)
	checkError(t, r.Register(candidate), nil)
	checkError(t, r.RegisterOverflowCounter(rejections, ""), nil)
	checkError(t, r.RegisterOverflowCounter("extra", ""), promtable.ErrDuplicateMetric)
	if got := r.Definitions(); len(got) != 3 || got[1].Name != candidate.Name || got[2].Name != rejections {
		t.Errorf("definitions: %+v", got)
	}
}

func TestDefinitionsAndMarkdown(t *testing.T) {
	d := promtable.Def{Name: duration, Help: "Time | elapsed\nin seconds.", Kind: promtable.KindHistogram, Labels: []string{"route"}, Buckets: []float64{1}}
	r := newRegistry(t, 0, d)
	checkError(t, r.RegisterOverflowCounter(rejections, "Overflow."), nil)
	d.Labels[0] = "mutated"
	d.Buckets[0] = 5
	defs := r.Definitions()
	defs[0].Labels[0] = "edited"
	defs[0].Buckets[0] = 7

	histogram(t, r, "a").Observe(1)
	if got := text(t, r); !strings.Contains(got, `request_duration_seconds_bucket{route="a",le="1"} 1`) {
		t.Errorf("definition mutated:\n%s", got)
	}

	const want = "| Name | Type | Labels | Meaning |\n|---|---|---|---|\n" +
		"| `request_duration_seconds` (`_bucket`, `_sum`, `_count`) | histogram | route | Time &#124; elapsed<br>in seconds. |\n" +
		"| `series_overflow_total` | counter |  | Overflow. |\n"
	if got := r.Markdown(); got != want {
		t.Errorf("Markdown:\n%s\nwant:\n%s", got, want)
	}
}

func TestStoredValidation(t *testing.T) {
	r := newRegistry(t, 0,
		promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{"a", "b"}},
		promtable.Def{Name: duration, Kind: promtable.KindHistogram},
	)
	checkError(t, r.RegisterOverflowCounter(rejections, ""), nil)
	checkError(t, r.Collect(nil), promtable.ErrInvalidCollector)
	_, err := r.Counter("missing")
	checkError(t, err, promtable.ErrUnknownMetric)
	_, err = r.Counter(duration + "_sum")
	checkError(t, err, promtable.ErrUnknownMetric)
	_, err = r.Counter(duration)
	checkError(t, err, promtable.ErrWrongKind)
	_, err = r.Counter(rejections)
	checkError(t, err, promtable.ErrWrongKind)
	_, err = r.Histogram(requests)
	checkError(t, err, promtable.ErrWrongKind)
	for _, labels := range [][]string{{"few"}, {"too", "many", "labels"}, {"\xff", "bad"}, {promtable.Other, promtable.Other}} {
		_, err = r.Counter(requests, labels...)
		checkError(t, err, promtable.ErrInvalidLabels)
	}
	labels := []string{"", promtable.Other}
	counter(t, r, labels...).Inc()
	labels[1] = "changed"
	h := histogram(t, r)
	h.Observe(math.NaN())
	h.Observe(math.Inf(-1))
	h.Observe(math.Inf(1))
	h.Observe(-1)
	if r.Dropped() != 3 || r.Overflow() != 0 {
		t.Errorf("dropped=%d overflow=%d", r.Dropped(), r.Overflow())
	}
	got := text(t, r)
	for _, want := range []string{`requests_total{a="",b="_other"} 1`, `request_duration_seconds_bucket{le="+Inf"} 1`, "request_duration_seconds_sum -1"} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
}

func TestZeroHandles(_ *testing.T) {
	var c promtable.Counter
	c.Inc()
	var g promtable.Gauge
	g.Set(3)
	g.Add(-1)
	var h promtable.Histogram
	h.Observe(1)
	h.Observe(math.NaN())
}

func TestNilRegistry(t *testing.T) {
	var r *promtable.Registry
	for _, f := range []func(){
		func() { _, _ = r.Counter(requests) },
		func() { _, _ = r.Gauge(remaining) },
		func() { _, _ = r.Histogram(duration) },
		func() { _ = r.Collect(nil) },
		func() { r.SetMax(1) },
	} {
		checkPanic(t, f, nil)
	}
}

func TestMustLookups(t *testing.T) {
	r := newRegistry(t, 0,
		promtable.Def{Name: requests, Kind: promtable.KindCounter},
		promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}},
		promtable.Def{Name: duration, Kind: promtable.KindHistogram},
	)
	r.MustCounter(requests).Add(2)
	g := r.MustGauge(remaining, "a")
	g.Set(-2)
	g.Add(0.5)
	r.MustHistogram(duration).Observe(1)
	r.MustGauge(remaining, "b").Set(math.NaN())
	r.MustGauge(remaining, "c").Set(math.Inf(-1))
	checkError(t, r.Collect(func(e promtable.Emit) error { return e(remaining, 3, "d") }), nil)
	got := text(t, r)
	for _, want := range []string{
		"requests_total 2",
		`lease_remaining_seconds{lease="a"} -1.5`,
		`lease_remaining_seconds{lease="b"} NaN`,
		`lease_remaining_seconds{lease="c"} -Inf`,
		`lease_remaining_seconds{lease="d"} 3`,
		duration + "_count 1",
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	checkPanic(t, func() { r.MustCounter("missing") }, promtable.ErrUnknownMetric)
	checkPanic(t, func() { r.MustGauge(requests) }, promtable.ErrWrongKind)
	checkPanic(t, func() { r.MustHistogram(duration, "extra") }, promtable.ErrInvalidLabels)
}

func checkPanic(t *testing.T, f func(), want error) {
	t.Helper()
	defer func() {
		t.Helper()
		got := recover()
		if got == nil {
			t.Fatal("expected panic")
		}
		if want != nil {
			err, _ := got.(error)
			checkError(t, err, want)
		}
	}()
	f()
}

func TestDefaultAndUnlimitedLimits(t *testing.T) {
	def := promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}}
	var zero promtable.Registry
	checkError(t, zero.Register(def), nil)
	for _, r := range []*promtable.Registry{&zero, newRegistry(t, 0, def)} {
		for i := range 10_000 {
			r.MustCounter(requests, strconv.Itoa(i))
		}
		if got := r.Overflow(); got != 0 {
			t.Fatalf("overflow at default limit = %d", got)
		}
		r.MustCounter(requests, "one-over")
		if got := r.Overflow(); got != 1 {
			t.Fatalf("overflow beyond default limit = %d", got)
		}
	}
	unlimited := newRegistry(t, -1, def)
	for i := range 10_001 {
		unlimited.MustCounter(requests, strconv.Itoa(i))
	}
	if got := unlimited.Overflow(); got != 0 {
		t.Fatalf("overflow with unlimited registry = %d", got)
	}
	unlimited.SetMax(0)
	unlimited.MustCounter(requests, "new")
	if got := unlimited.Overflow(); got != 1 {
		t.Fatalf("overflow after restoring default limit = %d", got)
	}
}

var errFixture = errors.New("fixture failed")

func TestCollectionErrors(t *testing.T) {
	for _, test := range []struct {
		want  error
		run   promtable.Collector
		name  string
		limit int64
	}{
		{errFixture, func(promtable.Emit) error { return errFixture }, "callback", 1},
		{promtable.ErrUnknownMetric, func(e promtable.Emit) error { return e("missing", 0) }, "unknown", 1},
		{promtable.ErrWrongKind, func(e promtable.Emit) error { return e(duration, 0) }, "wrong kind", 1},
		{promtable.ErrWrongKind, func(e promtable.Emit) error { return e(rejections, 0) }, "overflow counter", 1},
		{promtable.ErrInvalidLabels, func(e promtable.Emit) error { return e(remaining, 0) }, "bad labels", 1},
		{promtable.ErrInvalidValue, func(e promtable.Emit) error { return e(requests, -1, "other") }, "negative counter", 1},
		{promtable.ErrInvalidValue, func(e promtable.Emit) error { return e(requests, math.NaN(), "other") }, "nonfinite counter", 1},
		{promtable.ErrDuplicateSample, func(e promtable.Emit) error { return e(requests, 0, "stored") }, "duplicate stored at limit", 1},
		{
			promtable.ErrDuplicateSample, func(e promtable.Emit) error { _ = e(remaining, 0, "lease"); return nil },
			"ignored duplicate across collectors", 3,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := newRegistry(t, test.limit,
				promtable.Def{Name: remaining, Kind: promtable.KindGauge, Labels: []string{leaseLabel}},
				promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{"origin"}},
				promtable.Def{Name: duration, Kind: promtable.KindHistogram},
			)
			checkError(t, r.RegisterOverflowCounter(rejections, ""), nil)
			counter(t, r, "stored").Inc()
			checkError(t, r.Collect(func(e promtable.Emit) error { return e(remaining, 1, "lease") }), nil)
			checkError(t, r.Collect(test.run), nil)
			var b strings.Builder
			checkError(t, r.WriteText(&b), test.want)
			if b.Len() != 0 || r.Overflow() != 0 {
				t.Errorf("failed scrape wrote %q, overflow %d", b.String(), r.Overflow())
			}
		})
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errFixture }

func TestOutputErrors(t *testing.T) {
	r := newRegistry(t, 0, promtable.Def{Name: remaining, Kind: promtable.KindGauge})
	checkError(t, r.WriteText(failingWriter{}), errFixture)
	checkError(t, r.Collect(func(promtable.Emit) error { return errFixture }), nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusInternalServerError || w.Body.String() != "metrics collection failed\n" {
		t.Errorf("status=%d body=%q", w.Code, w.Body.String())
	}
}

func TestCollectorCanUpdateRegistry(t *testing.T) {
	r := newRegistry(t, 0, promtable.Def{Name: "tasks_total", Kind: promtable.KindCounter, Labels: []string{"state"}})
	checkError(t, r.Collect(func(e promtable.Emit) error {
		c, err := r.Counter("tasks_total", "started")
		if err != nil {
			return err
		}
		c.Inc()
		return e("tasks_total", 2, "finished")
	}), nil)
	first, second := text(t, r), text(t, r)
	if strings.Contains(first, `tasks_total{state="started"}`) || !strings.Contains(second, "tasks_total{state=\"finished\"} 2\ntasks_total{state=\"started\"} 2\n") {
		t.Errorf("first scrape:\n%s\nsecond scrape:\n%s", first, second)
	}
}
