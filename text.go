package promtable

import (
	"bufio"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

const contentType = "text/plain; version=0.0.4; charset=utf-8"

var (
	helpEscaper  = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
	labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
)

// WriteText writes Prometheus text format 0.0.4. Metric families follow
// registration order and series are sorted by label values. It returns a
// collector error before writing anything, or the writer's error. It does
// not close w.
func (r *Registry) WriteText(w io.Writer) error {
	families, overflow, err := r.scrape()
	if err != nil {
		return err
	}
	return writeText(w, families, overflow)
}

// ServeHTTP serves the same exposition as WriteText. A collection error
// yields 500. Mount the registry at a path and method of your choice.
func (r *Registry) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	families, overflow, err := r.scrape()
	if err != nil {
		http.Error(w, "metrics collection failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", contentType)
	_ = writeText(w, families, overflow) // A failed response write cannot be retried.
}

func writeText(w io.Writer, families []scrapedFamily, overflow uint64) error {
	bw := bufio.NewWriter(w)
	for _, f := range families {
		d := f.family.def
		if d.Help != "" {
			_, _ = bw.WriteString("# HELP " + d.Name + " " + helpEscaper.Replace(d.Help) + "\n")
		}
		_, _ = bw.WriteString("# TYPE " + d.Name + " " + d.Kind.String() + "\n")
		if f.overflow {
			writeSample(bw, d.Name, nil, nil, "", strconv.FormatUint(overflow, 10))
			continue
		}
		slices.SortFunc(f.samples, func(a, b sample) int { return slices.Compare(a.labels, b.labels) })
		for _, s := range f.samples {
			writeSeries(bw, d, s)
		}
	}
	return bw.Flush()
}

func writeSeries(w *bufio.Writer, d Def, s sample) {
	switch {
	case s.stored == nil:
		writeSample(w, d.Name, d.Labels, s.labels, "", formatFloat(s.value))
	case d.Kind == KindHistogram:
		counts, sum := s.stored.histogramSnapshot()
		var cumulative uint64
		for i, n := range counts {
			cumulative += n
			le := "+Inf"
			if i < len(d.Buckets) {
				le = formatFloat(d.Buckets[i])
			}
			writeSample(w, d.Name+"_bucket", d.Labels, s.labels, le, strconv.FormatUint(cumulative, 10))
		}
		writeSample(w, d.Name+"_sum", d.Labels, s.labels, "", formatFloat(sum))
		writeSample(w, d.Name+"_count", d.Labels, s.labels, "", strconv.FormatUint(cumulative, 10))
	default:
		writeSample(w, d.Name, d.Labels, s.labels, "", s.stored.scalarText(d.Kind))
	}
}

func (s *series) scalarText(kind Kind) string {
	s.mu.Lock()
	counter, gauge := s.counter, s.gauge
	s.mu.Unlock()
	if kind == KindGauge {
		return formatFloat(gauge)
	}
	return strconv.FormatUint(counter, 10)
}

func formatFloat(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

func writeSample(w *bufio.Writer, name string, keys, values []string, le, value string) {
	_, _ = w.WriteString(name)
	if len(keys) > 0 || le != "" {
		_ = w.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				_ = w.WriteByte(',')
			}
			_, _ = w.WriteString(k + `="` + labelEscaper.Replace(values[i]) + `"`)
		}
		if le != "" {
			if len(keys) > 0 {
				_ = w.WriteByte(',')
			}
			_, _ = w.WriteString(`le="` + le + `"`)
		}
		_ = w.WriteByte('}')
	}
	_ = w.WriteByte(' ')
	_, _ = w.WriteString(value)
	_ = w.WriteByte('\n')
}
