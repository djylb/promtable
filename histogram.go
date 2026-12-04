package promtable

import (
	"slices"
	"sync/atomic"
)

type distribution struct {
	bounds  []float64
	counts  []uint64 // individual buckets, then +Inf
	dropped *atomic.Uint64
	sum     float64
}

// Histogram is a reusable handle for a stored histogram. Copies share a
// series and can update it concurrently. A zero handle or a handle to a deleted
// series discards updates; one to a retired series counts them as dropped.
type Histogram struct{ s *series }

// Histogram finds or creates a stored histogram series. Labels follow definition order.
func (r *Registry) Histogram(name string, labels ...string) (Histogram, error) {
	s, err := r.get(name, KindHistogram, labels)
	return Histogram{s: s}, err
}

// MustHistogram is like Histogram but panics on error.
func (r *Registry) MustHistogram(name string, labels ...string) Histogram {
	h, err := r.Histogram(name, labels...)
	if err != nil {
		panic(err)
	}
	return h
}

// Stale is like Counter.Stale.
func (h Histogram) Stale() bool { return h.s == nil || h.s.stale.Load() }

// Observe records a finite value. Non-finite values on an active series
// are discarded and counted in Registry.HistogramDropped.
func (h Histogram) Observe(v float64) {
	if h.s == nil {
		return
	}
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	if !h.s.live() {
		return
	}
	d := h.s.histogram
	if !finite(v) {
		d.dropped.Add(1)
		return
	}
	i, _ := slices.BinarySearch(d.bounds, v)
	d.counts[i]++
	d.sum += v
}

func (s *series) histogramSnapshot() ([]uint64, float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.histogram.counts), s.histogram.sum
}
