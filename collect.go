package promtable

import (
	"fmt"
	"slices"
)

// Emit reports a gauge or a cumulative counter sample, with labels in
// definition order. Invalid values and duplicates of series already in the
// scrape fail collection. A valid new sample beyond its family's budget is
// omitted, counted as dropped, and Emit returns nil.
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
	stored  *series
	labels  []string
	value   float64
	count   uint64 // the value of a disposition counter, when counted
	counted bool
}

type scrapedFamily struct {
	family  *family
	seen    map[string]struct{}
	samples []sample
	limit   int64  // labeled series the budget keeps
	used    int64  // stored labeled series and accepted samples counted against it
	omitted uint64 // samples the budget omitted in this scrape
	budget  bool
}

// scrape snapshots definitions and series membership, then runs collectors.
func (r *Registry) scrape() ([]scrapedFamily, error) {
	r.mu.Lock()
	collectors := slices.Clone(r.collectors)
	families := make([]scrapedFamily, 0, len(r.families))
	for _, f := range r.families {
		ss := make([]sample, 0, len(f.series))
		for _, s := range f.series {
			ss = append(ss, sample{stored: s, labels: s.labels})
		}
		sf := scrapedFamily{family: f, samples: ss, limit: f.budget - 1, used: int64(len(ss)), budget: f.budget > 0}
		if f.budget > 0 && f.series[labelKey(slices.Repeat([]string{Other}, len(f.def.Labels)))] != nil {
			sf.used-- // the overflow series is the budget's own slot
		}
		families = append(families, sf)
	}
	r.mu.Unlock()

	if len(collectors) > 0 {
		if err := collectSamples(collectors, families); err != nil {
			return nil, err
		}
		for i := range families {
			families[i].family.dropped.Add(families[i].omitted)
		}
	}
	r.addDispositions(families)
	return families, nil
}

// addDispositions fills the disposition counters with one sample per
// budgeted family, after collectors have run.
func (r *Registry) addDispositions(families []scrapedFamily) {
	for i := range families {
		f := &families[i]
		var total func(*family) uint64
		switch f.family {
		case r.aggregated:
			total = func(f *family) uint64 { return f.aggregated.Load() }
		case r.dropped:
			total = func(f *family) uint64 { return f.dropped.Load() }
		default:
			continue
		}
		for _, b := range families {
			if b.family.def.Budget > 0 {
				f.samples = append(f.samples, sample{labels: []string{b.family.def.Name}, count: total(b.family), counted: true})
			}
		}
	}
}

func collectSamples(collectors []Collector, families []scrapedFamily) error {
	names := make(map[string]int, len(families))
	for i := range families {
		names[families[i].family.def.Name] = i
	}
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
		f := &families[i]
		if f.family.reserved {
			emitErr = fmt.Errorf("%w: %q is a disposition counter", ErrWrongKind, name)
			return emitErr
		}
		accepted, err := f.emit(v, labels, !f.budget || f.used < f.limit)
		switch {
		case err != nil:
			emitErr = err
		case accepted:
			f.used++
		default:
			f.omitted++
		}
		return emitErr
	}
	for _, collect := range collectors {
		err := collect(emit)
		if emitErr != nil {
			return emitErr
		}
		if err != nil {
			return err
		}
	}
	return nil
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
