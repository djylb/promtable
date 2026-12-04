# promtable

A Go registry for Prometheus text format 0.0.4. Register a table of metric
definitions, record counters, gauges, and histograms, and compute gauges or
cumulative counters at scrape time. The same table supplies the exposition and
a Markdown reference.

Requires Go 1.26. Uses only the Go standard library.

## Install

```sh
go get github.com/djylb/promtable
```

## Register and serve metrics

```go
import (
    "net/http"
    "time"

    "github.com/djylb/promtable"
)

func handler(now func() time.Time, expires time.Time) (http.Handler, error) {
    const requests = "requests_total"
    const active = "requests_in_flight"
    const remaining = "lease_remaining_seconds"

    r, err := promtable.New(
        promtable.Def{
            Name: requests, Help: "Requests served.", Kind: promtable.KindCounter,
            Labels: []string{"result"},
        },
        promtable.Def{
            Name: active, Help: "Requests in flight.", Kind: promtable.KindGauge,
        },
        promtable.Def{
            Name: remaining, Help: "Time left on the lease.", Kind: promtable.KindGauge,
        },
    )
    if err != nil {
        return nil, err
    }
    if err := r.RegisterDispositionCounters(
        "series_aggregated_total", "Series redirected to _other.",
        "series_dropped_total", "Series or samples over budget."); err != nil {
        return nil, err
    }
    if err := r.Collect(func(emit promtable.Emit) error {
        return emit(remaining, expires.Sub(now()).Seconds())
    }); err != nil {
        return nil, err
    }
    served := r.MustCounter(requests, "ok")
    inFlight := r.MustGauge(active)

    mux := http.NewServeMux()
    mux.Handle("GET /metrics", r)
    mux.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
        inFlight.Add(1)
        defer inFlight.Add(-1)
        served.Inc()
        w.WriteHeader(http.StatusNoContent)
    })
    return mux, nil
}
```

Pass `time.Now` in production and a fixed function in tests. Test the HTTP
handler with `httptest.NewRecorder`, or call `WriteText` with any `io.Writer`.
The registry starts no listeners or goroutines. The caller owns the HTTP server,
writer, and any resources captured by collectors. Collectors remain registered
for the lifetime of the registry. Stored handles keep their own series alive.

## Definitions and samples

- A zero `Registry` is an empty table. Registry
  methods require a non-nil receiver. Add definitions with `Register` or pass
  them to `New` in exposition order. A failed registration leaves the table
  intact. The registry copies definition slices.
- Metric and label names use the classic Prometheus ASCII syntax. Label names
  beginning with `__` are reserved, as is `le` on histograms. Help text and label
  values support UTF-8. Supply exactly one value per declared label, in order.
- Use `Counter`, `Gauge`, or `Histogram` on the registry to find or create
  a stored series. Each returns a reusable handle and an error. The
  `MustCounter`, `MustGauge`, and `MustHistogram` variants panic on lookup
  errors. Copies of a handle share its series, and zero handles discard updates.
- Counters use unsigned 64-bit addition. Stored gauges support `Set` and
  `Add` with `float64` values. `Histogram.Observe` records finite observations
  and returns no result. Histograms produce cumulative buckets, including
  `+Inf`, plus sum and count. Non-finite observations on active histograms are
  discarded and counted by `Registry.HistogramDropped()`.
- A collector emits gauges or finite, nonnegative cumulative counters. Gauges
  can represent `NaN` and infinities. Each series may appear once in a scrape.
  Call the emitter serially inside its callback. Different scrapes may run the
  same collector concurrently.
- `Delete(name, labels...)` removes a stored series and releases its slot.
  It returns false if the name and labels do not identify a stored series.
  All handles to a deleted series discard updates. A later lookup of the same
  name and labels can create a fresh series at zero. A scrape that took its
  membership snapshot before deletion can still render the old series, with
  its value frozen at deletion.
- `WriteText` returns collection errors before writing. It returns writer errors
  as-is. The HTTP handler sends status 500 for collection errors. Input errors
  match the package's sentinels with `errors.Is`.
- The registry and its handles support concurrent use. A scrape takes a
  snapshot of definitions, series membership, and collectors before calling
  collectors outside the registry lock. It reads values during rendering.
  The buckets and sum of each histogram come from one snapshot.
- Use `Definitions` for a copy of the table or `Markdown` for a rendered
  reference. Both follow registration order and leave collectors idle.

## Series budgets

`Def.Budget` bounds a labeled family. Its stored series and the samples
collectors emit in one scrape share one count of `n-1` labeled series; the
`n`th slot is the family's shared overflow series, whose labels are all
`_other`, used by stored lookups only. A family without a budget is unbounded. A lookup of a new
label tuple beyond that is redirected to the overflow series, which is always
available. The all-`_other` tuple is reserved for lookups and collectors; pass
it to `Delete` to remove the overflow series.

`SetBudgets` replaces the budgets by family name, atomically; a family left
out returns to its declared `Def.Budget`. A family over its new budget keeps
its first labeled series in label order and retires the others. Each update
through a handle to a retired series is discarded and counted as dropped; after
an explicit `Delete` it is discarded without counting.

`RegisterDispositionCounters` publishes what the budgets did, labeled by family
name for every family with a `Budget`:

- the aggregated counter counts each lookup of an absent label tuple that was
  redirected to the overflow series, including repeated attempts.
  `Stale` on a Counter, Gauge or Histogram handle tells such a handle, or one
  whose series was retired or deleted, so a caller that caches handles looks it
  up again. Existing-series lookups and handle updates do not count.
- the dropped counter counts collector samples omitted by the budget, one per
  sample in each successful scrape (a failed scrape counts nothing), series retired by `SetBudgets`, one
  per series, and updates through handles to retired series, one per update.

The two counters tell merged observations from lost ones. They are exempt from
budgets.

## Exposition format and extensions

The registry serves only Prometheus text format 0.0.4 through `WriteText` and
`ServeHTTP`. A future OpenMetrics encoder can use the same definitions and
scrape snapshot through an explicit format API. Exemplars would need recording
methods and snapshot fields for exemplar values and labels, with exposition in
the OpenMetrics encoder. Summaries would add a metric kind with its own
observation and quantile configuration, using the same registry and series
lifecycle.

## License

[Apache License 2.0](LICENSE).
