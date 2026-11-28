package promtable_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	"github.com/djylb/promtable"
)

// Register a table of definitions, record into handles, compute a gauge at
// scrape time and write the Prometheus text exposition.
func Example() {
	now := time.Unix(1000, 0)
	expires := now.Add(90 * time.Second)

	r, err := promtable.New(promtable.Options{},
		promtable.Def{
			Name: "requests_total", Help: "Requests served.", Kind: promtable.KindCounter,
			Labels: []string{"result"},
		},
		promtable.Def{
			Name: "requests_in_flight", Help: "Requests in flight.", Kind: promtable.KindGauge,
		},
		promtable.Def{
			Name: "lease_remaining_seconds", Help: "Time left on the lease.", Kind: promtable.KindGauge,
		},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	if err := r.Collect(func(emit promtable.Emit) error {
		return emit("lease_remaining_seconds", expires.Sub(now).Seconds())
	}); err != nil {
		fmt.Println(err)
		return
	}

	served := r.MustCounter("requests_total", "ok")
	inFlight := r.MustGauge("requests_in_flight")
	inFlight.Add(1)
	served.Inc()
	served.Add(2)

	if err := r.WriteText(os.Stdout); err != nil {
		fmt.Println(err)
	}
	// Output:
	// # HELP requests_total Requests served.
	// # TYPE requests_total counter
	// requests_total{result="ok"} 3
	// # HELP requests_in_flight Requests in flight.
	// # TYPE requests_in_flight gauge
	// requests_in_flight 1
	// # HELP lease_remaining_seconds Time left on the lease.
	// # TYPE lease_remaining_seconds gauge
	// lease_remaining_seconds 90
}

// A registry is an http.Handler. Mount it on a mux and test it with
// httptest.
func ExampleRegistry_ServeHTTP() {
	r, err := promtable.New(promtable.Options{},
		promtable.Def{
			Name: "request_duration_seconds", Help: "Request latency.", Kind: promtable.KindHistogram,
			Buckets: []float64{0.1, 1},
		},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	latency := r.MustHistogram("request_duration_seconds")
	latency.Observe(0.05)
	latency.Observe(0.5)

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", r)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil))
	fmt.Println(rec.Code)
	fmt.Print(rec.Body.String())
	// Output:
	// 200
	// # HELP request_duration_seconds Request latency.
	// # TYPE request_duration_seconds histogram
	// request_duration_seconds_bucket{le="0.1"} 1
	// request_duration_seconds_bucket{le="1"} 2
	// request_duration_seconds_bucket{le="+Inf"} 2
	// request_duration_seconds_sum 0.55
	// request_duration_seconds_count 2
}

// The same table renders a Markdown reference.
func ExampleRegistry_Markdown() {
	r, err := promtable.New(promtable.Options{},
		promtable.Def{Name: "requests_total", Help: "Requests served.", Kind: promtable.KindCounter, Labels: []string{"result"}},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Print(r.Markdown())
	// Output:
	// | Name | Type | Labels | Meaning |
	// |---|---|---|---|
	// | `requests_total` | counter | result | Requests served. |
}
