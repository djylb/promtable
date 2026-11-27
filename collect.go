package promtable

import (
	"fmt"
	"slices"
)

// Emit reports a gauge or a cumulative counter sample, with labels in
// definition order. Invalid values and duplicates of series already in the
// scrape fail collection. A valid new sample beyond the series limit is
// dropped and Emit returns nil.
type Emit func(name string, v float64, labels ...string) error

// Collector reports samples at scrape time. Call emit serially, during the
// callback only. Collectors may run concurrently for different scrapes and
// must synchronize any shared state. A callback error aborts the scrape.
type Collector func(emit Emit) error

// Collect adds a collector. Collectors run in registration order, outside
// the registry lock. The registry retains the callback for its lifetime.
func (r *Registry) Collect(c Collector) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c == nil {
		return ErrInvalidCollector
	}
	r.collectors = append(r.collectors, c)
	return nil
}

type sample struct {
	stored *series
	labels []string
	value  float64
}

type scrapedFamily struct {
	family   *family
	seen     map[string]struct{}
	samples  []sample
	overflow bool
}

// scrape snapshots definitions and series membership, then runs collectors.
func (r *Registry) scrape() ([]scrapedFamily, uint64, error) {
	r.mu.Lock()
	limit, held := r.seriesLimit(), r.held
	collectors := slices.Clone(r.collectors)
	families := make([]scrapedFamily, 0, len(r.families))
	for _, f := range r.families {
		ss := make([]sample, 0, len(f.series))
		for _, s := range f.series {
			ss = append(ss, sample{stored: s, labels: s.labels})
		}
		families = append(families, scrapedFamily{family: f, samples: ss, overflow: f == r.overflowFamily})
	}
	r.mu.Unlock()

	if len(collectors) > 0 {
		dropped, err := collectSamples(collectors, families, limit, held)
		if err != nil {
			return nil, 0, err
		}
		r.overflow.Add(dropped)
	}
	return families, r.overflow.Load(), nil
}

func collectSamples(collectors []Collector, families []scrapedFamily, limit, used int64) (uint64, error) {
	names := make(map[string]int, len(families))
	for i := range families {
		names[families[i].family.def.Name] = i
	}
	var dropped uint64
	var emitErr error
	emit := func(name string, v float64, labels ...string) error {
		if emitErr != nil {
			return emitErr
		}
		i, ok := names[name]
		if !ok {
			emitErr = fmt.Errorf("%w: %q", ErrUnknownMetric, name)
			return emitErr
		}
		if families[i].overflow {
			emitErr = fmt.Errorf("%w: %q is the overflow counter", ErrWrongKind, name)
			return emitErr
		}
		accepted, err := families[i].emit(v, labels, limit <= 0 || used < limit)
		switch {
		case err != nil:
			emitErr = err
		case accepted:
			used++
		default:
			dropped++
		}
		return emitErr
	}
	for _, collect := range collectors {
		err := collect(emit)
		if emitErr != nil {
			return 0, emitErr
		}
		if err != nil {
			return 0, err
		}
	}
	return dropped, nil
}

func (f *scrapedFamily) emit(v float64, labels []string, admit bool) (bool, error) {
	d := f.family.def
	switch d.Kind {
	case KindGauge:
	case KindCounter:
		if v < 0 || !finite(v) {
			return false, fmt.Errorf("%w: %q needs a finite, nonnegative counter value", ErrInvalidValue, d.Name)
		}
	default:
		return false, fmt.Errorf("%w: %q is a histogram", ErrWrongKind, d.Name)
	}
	key, err := d.labelKey(labels, false)
	if err != nil {
		return false, err
	}
	if f.seen == nil && (admit || len(f.samples) > 0) {
		f.seen = make(map[string]struct{}, len(f.samples)+1)
		for _, s := range f.samples {
			f.seen[labelKey(s.labels)] = struct{}{}
		}
	}
	if _, ok := f.seen[key]; ok {
		return false, fmt.Errorf("%w: %q", ErrDuplicateSample, d.Name)
	}
	if !admit {
		return false, nil
	}
	f.seen[key] = struct{}{}
	f.samples = append(f.samples, sample{labels: slices.Clone(labels), value: v})
	return true, nil
}
