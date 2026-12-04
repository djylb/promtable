package promtable

// Counter is a reusable handle for a stored counter. Copies share a series
// and can update it concurrently. A zero handle or a handle to a deleted
// series discards updates; one to a retired series counts them as dropped.
type Counter struct{ s *series }

// Counter finds or creates a stored counter series. Labels follow definition order.
func (r *Registry) Counter(name string, labels ...string) (Counter, error) {
	s, err := r.get(name, KindCounter, labels)
	return Counter{s: s}, err
}

// MustCounter is like Counter but panics on error.
func (r *Registry) MustCounter(name string, labels ...string) Counter {
	c, err := r.Counter(name, labels...)
	if err != nil {
		panic(err)
	}
	return c
}

// Add adds n using unsigned 64-bit arithmetic.
func (c Counter) Add(n uint64) {
	if c.s == nil {
		return
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if c.s.live() {
		c.s.counter += n
	}
}

// Inc adds one.
func (c Counter) Inc() { c.Add(1) }

// Stale reports whether the handle should be looked up again: it is the
// shared overflow series, or its series was retired or deleted. A zero handle
// is stale. A caller that caches handles looks a stale one up again, so a
// larger budget can admit the real series and a retired one is replaced.
func (c Counter) Stale() bool { return c.s == nil || c.s.stale.Load() }

// Gauge is a reusable handle for a stored gauge. Copies share a series and
// can update it concurrently. A zero handle or a handle to a deleted
// series discards updates; one to a retired series counts them as dropped.
type Gauge struct{ s *series }

// Gauge finds or creates a stored gauge series. Labels follow definition order.
func (r *Registry) Gauge(name string, labels ...string) (Gauge, error) {
	s, err := r.get(name, KindGauge, labels)
	return Gauge{s: s}, err
}

// MustGauge is like Gauge but panics on error.
func (r *Registry) MustGauge(name string, labels ...string) Gauge {
	g, err := r.Gauge(name, labels...)
	if err != nil {
		panic(err)
	}
	return g
}

// Stale is like Counter.Stale.
func (g Gauge) Stale() bool { return g.s == nil || g.s.stale.Load() }

// Set replaces the gauge value with v.
func (g Gauge) Set(v float64) {
	if g.s == nil {
		return
	}
	g.s.mu.Lock()
	defer g.s.mu.Unlock()
	if g.s.live() {
		g.s.gauge = v
	}
}

// Add adds v to the gauge using floating-point arithmetic.
func (g Gauge) Add(v float64) {
	if g.s == nil {
		return
	}
	g.s.mu.Lock()
	defer g.s.mu.Unlock()
	if g.s.live() {
		g.s.gauge += v
	}
}
