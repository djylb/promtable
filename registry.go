package promtable

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
)

// Other is the label value used in all labels of a stored overflow series.
const Other = "_other"

type family struct {
	series     map[string]*series // guarded by Registry.mu
	def        Def
	budget     int64         // effective budget, guarded by Registry.mu
	aggregated atomic.Uint64 // lookups redirected to the overflow series
	dropped    atomic.Uint64 // observations or groups the budget did not keep
	reserved   bool          // a disposition counter
}

type series struct {
	histogram *distribution
	labels    []string
	mu        sync.Mutex // guards the values and deletion
	counter   uint64
	gauge     float64
	deleted   bool
	retired   *atomic.Uint64 // set when a smaller budget retired the series: updates count as dropped
	other     bool           // the family's shared overflow series
	stale     atomic.Bool    // overflow, retired or deleted: look the series up again
}

// Registry holds metric definitions, recorded series, and scrape-time
// collectors. Its zero value is an empty registry. Its methods require a
// non-nil receiver and are safe for concurrent use. A Registry must not be
// copied after first use.
type Registry struct {
	mu          sync.Mutex
	names       map[string]*family // family names and reserved histogram sample names
	families    []*family
	collectors  []Collector
	aggregated  *family
	dropped     *family
	histDropped *atomic.Uint64 // allocated when the first histogram is stored
}

// New creates a registry and registers defs in order.
func New(defs ...Def) (*Registry, error) {
	r := &Registry{}
	if err := r.Register(defs...); err != nil {
		return nil, err
	}
	return r, nil
}

// Register adds definitions in order, copying their label and bucket slices.
// If any definition is invalid or conflicts with another, none are added.
func (r *Registry) Register(defs ...Def) error {
	return r.register(defs, false)
}

// RegisterDispositionCounters adds the two counters that report what the
// budgets did, labeled by family name (`family`) and exposed in registration
// order for every family with a Budget. Both counters are exempt from budgets.
//
// aggregated counts lookups of a stored series that was absent over budget
// and was redirected to the family's overflow series. dropped counts what a
// budget did not keep: collector samples omitted from a scrape, one per
// sample and scrape, series retired when SetBudgets shrinks a budget, one per
// series, and updates through handles to retired series, one per update.
// Updates through a handle after an explicit Delete are discarded without
// counting.
func (r *Registry) RegisterDispositionCounters(aggregated, aggregatedHelp, dropped, droppedHelp string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.aggregated != nil {
		return fmt.Errorf("%w: disposition counters already registered as %q", ErrDuplicateMetric, r.aggregated.def.Name)
	}
	defs := []Def{
		{Name: aggregated, Help: aggregatedHelp, Kind: KindCounter, Labels: []string{"family"}},
		{Name: dropped, Help: droppedHelp, Kind: KindCounter, Labels: []string{"family"}},
	}
	if err := r.registerLocked(defs, true); err != nil {
		return err
	}
	n := len(r.families)
	r.aggregated, r.dropped = r.families[n-2], r.families[n-1]
	return nil
}

func (r *Registry) register(defs []Def, reserved bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registerLocked(defs, reserved)
}

func (r *Registry) registerLocked(defs []Def, reserved bool) error {
	index := make(map[string]*family, len(defs))
	families := make([]*family, 0, len(defs))
	for _, d := range defs {
		if err := d.validate(); err != nil {
			return err
		}
		f := &family{def: d.clone(), budget: d.Budget, reserved: reserved}
		names := []string{d.Name}
		if d.Kind == KindHistogram {
			names = append(names, d.Name+"_bucket", d.Name+"_sum", d.Name+"_count")
		}
		for _, name := range names {
			if r.names[name] != nil || index[name] != nil {
				return fmt.Errorf("%w: %q", ErrDuplicateMetric, name)
			}
			index[name] = f
		}
		families = append(families, f)
	}
	if r.names == nil {
		r.names = index
	} else {
		maps.Copy(r.names, index)
	}
	r.families = append(r.families, families...)
	return nil
}

// Definitions returns a deep copy of the definitions in registration order.
func (r *Registry) Definitions() []Def {
	r.mu.Lock()
	defer r.mu.Unlock()
	defs := make([]Def, 0, len(r.families))
	for _, f := range r.families {
		defs = append(defs, f.def.clone())
	}
	return defs
}

// SetBudgets replaces the budgets of the families declared with a Budget.
// A family absent from budgets returns to its declared Budget; a name that
// was declared without one, or a value below one, fails with
// ErrInvalidBudget and changes nothing. A budget counts the family's one
// shared overflow series, so a budget of n keeps n-1 labeled series.
//
// A family over its new budget keeps its first labeled series in label order
// and retires the rest, counting each retired series as dropped. Existing
// handles to retired series discard further updates, each counted as dropped;
// the overflow series is always kept.
func (r *Registry) SetBudgets(budgets map[string]int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, n := range budgets {
		f := r.names[name]
		if f == nil || f.def.Name != name || f.def.Budget == 0 || n < 1 {
			return fmt.Errorf("%w: %q = %d", ErrInvalidBudget, name, n)
		}
	}
	for _, f := range r.families {
		if f.def.Budget == 0 {
			continue
		}
		f.budget = f.def.Budget
		if n, ok := budgets[f.def.Name]; ok {
			f.budget = n
		}
		f.retire()
	}
	return nil
}

// live reports whether an update applies. An update to a retired series
// counts as dropped; one to a deleted series is discarded. The caller holds s.mu.
func (s *series) live() bool {
	if !s.deleted {
		return true
	}
	if s.retired != nil {
		s.retired.Add(1)
	}
	return false
}

// retire drops the labeled series beyond the budget. The caller holds r.mu.
func (f *family) retire() {
	var kept []*series
	for _, s := range f.series {
		if !s.other {
			kept = append(kept, s)
		}
	}
	if int64(len(kept)) <= f.budget-1 {
		return
	}
	slices.SortFunc(kept, func(a, b *series) int { return slices.Compare(a.labels, b.labels) })
	for _, s := range kept[f.budget-1:] {
		s.mu.Lock()
		s.deleted = true
		s.retired = &f.dropped
		s.mu.Unlock()
		s.stale.Store(true)
		delete(f.series, labelKey(s.labels))
		f.dropped.Add(1)
	}
}

// HistogramDropped counts non-finite observations discarded by active histograms.
func (r *Registry) HistogramDropped() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.histDropped == nil {
		return 0
	}
	return r.histDropped.Load()
}

// Delete removes a stored series and frees its slot. It returns false if
// the name or labels do not identify a stored series. Use the all-Other
// label tuple to delete a family's shared overflow series. Outstanding
// handles discard subsequent updates, even if the same series is recreated.
func (r *Registry) Delete(name string, labels ...string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.names[name]
	if f == nil || f.def.Name != name {
		return false
	}
	key, err := f.def.labelKey(labels, true)
	if err != nil {
		return false
	}
	s := f.series[key]
	if s == nil {
		return false
	}
	s.mu.Lock()
	s.deleted = true
	s.mu.Unlock()
	s.stale.Store(true)
	delete(f.series, key)
	return true
}

func (r *Registry) get(name string, kind Kind, labels []string) (*series, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.names[name]
	if f == nil || f.def.Name != name {
		return nil, fmt.Errorf("%w: %q", ErrUnknownMetric, name)
	}
	if f.def.Kind != kind || f.reserved {
		return nil, fmt.Errorf("%w: %q is not a stored %s", ErrWrongKind, name, kind)
	}
	key, err := f.def.labelKey(labels, false)
	if err != nil {
		return nil, err
	}
	if s := f.series[key]; s != nil {
		return s, nil
	}
	overflow := false
	if f.budget > 0 {
		other := slices.Repeat([]string{Other}, len(labels))
		okey := labelKey(other)
		kept := int64(len(f.series))
		if f.series[okey] != nil {
			kept--
		}
		if kept >= f.budget-1 {
			f.aggregated.Add(1)
			if s := f.series[okey]; s != nil {
				return s, nil
			}
			labels, key = other, okey
			overflow = true
		}
	}
	s := &series{labels: slices.Clone(labels), other: overflow}
	s.stale.Store(overflow)
	if kind == KindHistogram {
		if r.histDropped == nil {
			r.histDropped = new(atomic.Uint64)
		}
		s.histogram = &distribution{
			bounds:  f.def.Buckets,
			counts:  make([]uint64, len(f.def.Buckets)+1),
			dropped: r.histDropped,
		}
	}
	if f.series == nil {
		f.series = make(map[string]*series)
	}
	f.series[key] = s
	return s, nil
}
