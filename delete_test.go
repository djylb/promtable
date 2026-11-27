package promtable_test

import (
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/djylb/promtable"
)

func TestDeleteWithInFlightScrape(t *testing.T) {
	r := newRegistry(t, 3,
		promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}},
		promtable.Def{Name: inFlight, Kind: promtable.KindGauge},
		promtable.Def{Name: duration, Kind: promtable.KindHistogram},
	)
	c := r.MustCounter(requests, "ok")
	g := r.MustGauge(inFlight)
	h := r.MustHistogram(duration)
	c.Add(1)
	g.Set(2)
	h.Observe(3)
	h.Observe(math.NaN())

	snapshotted, resume := make(chan struct{}), make(chan struct{})
	capture := sync.OnceFunc(func() {
		close(snapshotted)
		<-resume
	})
	checkError(t, r.Collect(func(promtable.Emit) error { capture(); return nil }), nil)
	scrape := make(chan string, 1)
	var scrapeErr error
	go func() {
		var b strings.Builder
		scrapeErr = r.WriteText(&b)
		scrape <- b.String()
	}()
	<-snapshotted
	for _, call := range []struct {
		name   string
		labels []string
	}{
		{requests, []string{"ok"}},
		{inFlight, nil},
		{duration, nil},
	} {
		if !r.Delete(call.name, call.labels...) || r.Delete(call.name, call.labels...) {
			t.Errorf("unexpected deletion result for %q", call.name)
		}
	}
	r.MustCounter(requests, "new").Add(4)
	r.MustGauge(inFlight).Set(5)
	r.MustHistogram(duration).Observe(6)

	c.Inc()
	g.Set(99)
	g.Add(1)
	h.Observe(99)
	h.Observe(math.NaN())
	close(resume)
	before := <-scrape
	checkError(t, scrapeErr, nil)
	for _, want := range []string{
		`requests_total{result="ok"} 1`,
		"in_flight 2",
		"request_duration_seconds_sum 3",
		duration + "_count 1",
	} {
		if !strings.Contains(before, want+"\n") {
			t.Errorf("missing %q in original scrape\n%s", want, before)
		}
	}
	after := text(t, r)
	for _, want := range []string{
		`requests_total{result="new"} 4`,
		"in_flight 5",
		"request_duration_seconds_sum 6",
		duration + "_count 1",
	} {
		if !strings.Contains(after, want+"\n") {
			t.Errorf("missing %q after deletion\n%s", want, after)
		}
	}
	if strings.Contains(after, `result="ok"`) || r.Overflow() != 0 || r.Dropped() != 1 {
		t.Errorf("overflow=%d dropped=%d, scrape\n%s", r.Overflow(), r.Dropped(), after)
	}
}

func TestDeleteOverflowAndValidateLabels(t *testing.T) {
	r := newRegistry(t, 1, promtable.Def{Name: requests, Kind: promtable.KindCounter, Labels: []string{resultLabel}})
	checkError(t, r.RegisterOverflowCounter(rejections, ""), nil)
	r.MustCounter(requests, "ok").Inc()
	overflow := r.MustCounter(requests, "over")
	overflow.Inc()
	for _, name := range []string{"unknown", rejections, requests} {
		if r.Delete(name) {
			t.Errorf("deleted %q with no labels", name)
		}
	}
	if r.Delete(requests, "\xff") || r.Delete(requests, "over") {
		t.Error("deleted a series that was never stored with those labels")
	}
	if !r.Delete(requests, promtable.Other) {
		t.Fatal("shared overflow series was not deleted")
	}
	r.MustCounter(requests, "another").Add(2)
	overflow.Inc()
	if got := text(t, r); !strings.Contains(got, `requests_total{result="_other"} 2`+"\n") {
		t.Errorf("recreated overflow series\n%s", got)
	}
}

func TestConcurrentDeleteAndUpdates(t *testing.T) {
	r := newRegistry(t, 1, promtable.Def{Name: inFlight, Kind: promtable.KindGauge})
	old := r.MustGauge(inFlight)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		for range 100 {
			old.Add(1)
		}
	})
	wg.Go(func() {
		<-start
		for range 100 {
			r.Delete(inFlight)
			r.MustGauge(inFlight).Add(1)
		}
	})
	wg.Go(func() {
		<-start
		for range 100 {
			var b strings.Builder
			if err := r.WriteText(&b); err != nil {
				t.Error(err)
				return
			}
		}
	})
	close(start)
	wg.Wait()
	old.Set(50)
	if got := text(t, r); !strings.Contains(got, "in_flight 1\n") || r.Overflow() != 0 {
		t.Errorf("overflow=%d, scrape\n%s", r.Overflow(), got)
	}
}
