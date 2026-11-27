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

const defaultLimit = 10_000

// Options configures a registry. A zero Limit uses the default of 10,000
// series. A negative Limit disables the series limit.
type Options struct {
	Limit int64
}

type family struct {
	series map[string]*series // guarded by Registry.mu
	def    Def
}

type series struct {
	histogram *distribution
	labels    []string
	mu        sync.Mutex // guards the values and deletion
	counter   uint64
	gauge     float64
	deleted   bool
}

// Registry holds metric definitions, recorded series, and scrape-time
// collectors. Its zero value is an empty registry with the default limit.
// Its methods require a non-nil receiver and are safe for concurrent use.
// A Registry must not be copied after first use.
type Registry struct {
	mu             sync.Mutex
	names          map[string]*family // family names and reserved histogram sample names
	families       []*family
	collectors     []Collector
	overflowFamily *family
	dropped        *atomic.Uint64 // allocated when the first histogram is stored
	limit          int64
	held           int64
	overflow       atomic.Uint64
}

// New creates a registry with the given options and registers defs in order.
func New(options Options, defs ...Def) (*Registry, error) {
	r := &Registry{limit: options.Limit}
	if err := r.Register(defs...); err != nil {
		return nil, err
	}
	return r, nil
}

// Register adds definitions in order, copying their label and bucket slices.
// If any definition is invalid or conflicts with another, none are added.
func (r *Registry) Register(defs ...Def) error {
	return r.register(false, defs...)
}

// RegisterOverflowCounter adds one optional unlabeled counter reporting
// Overflow. It is exempt from the series limit and its definition appears
// in registration order.
func (r *Registry) RegisterOverflowCounter(name, help string) error {
	return r.register(true, Def{Name: name, Help: help, Kind: KindCounter})
}

func (r *Registry) register(overflow bool, defs ...Def) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if overflow && r.overflowFamily != nil {
		return fmt.Errorf("%w: overflow counter already registered as %q", ErrDuplicateMetric, r.overflowFamily.def.Name)
	}
	index := make(map[string]*family, len(defs))
	families := make([]*family, 0, len(defs))
	for _, d := range defs {
		if err := d.validate(); err != nil {
			return err
		}
		f := &family{def: d.clone()}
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
	if overflow {
		r.overflowFamily = families[0]
	}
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

// SetMax changes the shared limit on recorded series and scrape-time samples.
// Zero restores the default of 10,000 and a negative limit disables the
// limit. Existing series and handles stay valid.
// At the limit, a metric can create one additional stored overflow series,
// which counts towards the limit on later lookups and scrapes. Further
// collector samples are dropped.
func (r *Registry) SetMax(limit int64) {
	r.mu.Lock()
	r.limit = limit
	r.mu.Unlock()
}

func (r *Registry) seriesLimit() int64 {
	if r.limit == 0 {
		return defaultLimit
	}
	return r.limit
}

// Overflow counts new series requests redirected or dropped by the series
// limit. Stored lookups count when the requested series is absent, even if
// its shared overflow series exists. Collector samples count per successful
// collection. Lookups of existing series and handle updates do not count.
func (r *Registry) Overflow() uint64 { return r.overflow.Load() }

// Dropped counts non-finite observations discarded by active histograms.
func (r *Registry) Dropped() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropped == nil {
		return 0
	}
	return r.dropped.Load()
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
	delete(f.series, key)
	r.held--
	return true
}

func (r *Registry) get(name string, kind Kind, labels []string) (*series, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.names[name]
	if f == nil || f.def.Name != name {
		return nil, fmt.Errorf("%w: %q", ErrUnknownMetric, name)
	}
	if f.def.Kind != kind || f == r.overflowFamily {
		return nil, fmt.Errorf("%w: %q is not a stored %s", ErrWrongKind, name, kind)
	}
	key, err := f.def.labelKey(labels, false)
	if err != nil {
		return nil, err
	}
	if s := f.series[key]; s != nil {
		return s, nil
	}
	if limit := r.seriesLimit(); limit > 0 && r.held >= limit {
		r.overflow.Add(1)
		labels = slices.Repeat([]string{Other}, len(labels))
		key = labelKey(labels)
		if s := f.series[key]; s != nil {
			return s, nil
		}
	} else {
		labels = slices.Clone(labels)
	}
	s := &series{labels: labels}
	if kind == KindHistogram {
		if r.dropped == nil {
			r.dropped = new(atomic.Uint64)
		}
		s.histogram = &distribution{
			bounds:  f.def.Buckets,
			counts:  make([]uint64, len(f.def.Buckets)+1),
			dropped: r.dropped,
		}
	}
	if f.series == nil {
		f.series = make(map[string]*series)
	}
	f.series[key] = s
	r.held++
	return s, nil
}
