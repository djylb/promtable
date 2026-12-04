package promtable

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

// Kind is the type of a metric family.
type Kind uint8

const (
	// KindCounter is a monotonically increasing total.
	KindCounter Kind = iota + 1
	// KindGauge is a value that can increase or decrease.
	KindGauge
	// KindHistogram is a distribution of observations over fixed bucket bounds.
	KindHistogram
)

// String returns the Prometheus type name, or "unknown" for an invalid kind.
func (k Kind) String() string {
	switch k {
	case KindCounter:
		return "counter"
	case KindGauge:
		return "gauge"
	case KindHistogram:
		return "histogram"
	default:
		return "unknown"
	}
}

// Def declares a metric family. Labels names its labels in argument order.
// Buckets is for histograms and holds finite, strictly increasing upper
// bounds. Every histogram has an implicit +Inf bucket.
//
// Budget, when positive, bounds a labeled family: its stored series and the
// samples collectors emit in one scrape share it as n-1 labeled series plus
// the family's one shared overflow series, which collectors cannot use (see
// Registry.SetBudgets). Zero leaves the family unbounded.
type Def struct {
	Name    string
	Help    string
	Kind    Kind
	Labels  []string
	Buckets []float64
	Budget  int64
}

var (
	// ErrInvalidDefinition indicates an invalid name, type, help, label name, or bucket bound.
	ErrInvalidDefinition = errors.New("promtable: invalid definition")
	// ErrDuplicateMetric indicates a name collision or a second pair of disposition counters.
	ErrDuplicateMetric = errors.New("promtable: duplicate metric")
	// ErrUnknownMetric indicates a name that has no registered definition.
	ErrUnknownMetric = errors.New("promtable: unknown metric")
	// ErrWrongKind indicates that a metric cannot be used in the requested way.
	ErrWrongKind = errors.New("promtable: wrong metric kind")
	// ErrInvalidBudget indicates a budget that is not a positive number or
	// names a family that has no budget.
	ErrInvalidBudget = errors.New("promtable: invalid budget")
	// ErrInvalidLabels indicates a bad label count, invalid UTF-8, or the reserved overflow tuple.
	ErrInvalidLabels = errors.New("promtable: invalid labels")
	// ErrInvalidValue indicates an invalid counter sample emitted by a collector.
	ErrInvalidValue = errors.New("promtable: invalid value")
	// ErrDuplicateSample indicates a second sample for a series in the same scrape.
	ErrDuplicateSample = errors.New("promtable: duplicate sample")
	// ErrInvalidCollector indicates a nil collector.
	ErrInvalidCollector = errors.New("promtable: invalid collector")
)

var (
	metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
	labelName  = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
)

func (d Def) clone() Def {
	d.Labels = slices.Clone(d.Labels)
	d.Buckets = slices.Clone(d.Buckets)
	return d
}

func (d Def) validate() error {
	if !metricName.MatchString(d.Name) {
		return fmt.Errorf("%w: metric name %q", ErrInvalidDefinition, d.Name)
	}
	if !utf8.ValidString(d.Help) {
		return fmt.Errorf("%w: %q help is not UTF-8", ErrInvalidDefinition, d.Name)
	}
	if d.Budget < 0 || (d.Budget > 0 && len(d.Labels) == 0) {
		return fmt.Errorf("%w: %q needs labels and a positive budget", ErrInvalidBudget, d.Name)
	}
	switch d.Kind {
	case KindCounter, KindGauge:
		if len(d.Buckets) != 0 {
			return fmt.Errorf("%w: %q has buckets but is a %s", ErrInvalidDefinition, d.Name, d.Kind)
		}
	case KindHistogram:
		for i, b := range d.Buckets {
			if !finite(b) || (i > 0 && b <= d.Buckets[i-1]) {
				return fmt.Errorf("%w: %q bucket %d must be finite and strictly increasing", ErrInvalidDefinition, d.Name, i)
			}
		}
	default:
		return fmt.Errorf("%w: %q has kind %d", ErrInvalidDefinition, d.Name, d.Kind)
	}
	seen := make(map[string]struct{}, len(d.Labels))
	for _, label := range d.Labels {
		if !labelName.MatchString(label) || strings.HasPrefix(label, "__") || (d.Kind == KindHistogram && label == "le") {
			return fmt.Errorf("%w: %q label name %q is invalid or reserved", ErrInvalidDefinition, d.Name, label)
		}
		if _, ok := seen[label]; ok {
			return fmt.Errorf("%w: %q repeats label %q", ErrInvalidDefinition, d.Name, label)
		}
		seen[label] = struct{}{}
	}
	return nil
}

func (d Def) labelKey(labels []string, allowOther bool) (string, error) {
	if len(labels) != len(d.Labels) {
		return "", fmt.Errorf("%w: %q takes %d values, got %d", ErrInvalidLabels, d.Name, len(d.Labels), len(labels))
	}
	allOther := len(labels) > 0
	for i, v := range labels {
		if !utf8.ValidString(v) {
			return "", fmt.Errorf("%w: label %q of %q is not UTF-8", ErrInvalidLabels, d.Labels[i], d.Name)
		}
		allOther = allOther && v == Other
	}
	if allOther && !allowOther {
		return "", fmt.Errorf("%w: %q reserves the all-%q tuple", ErrInvalidLabels, d.Name, Other)
	}
	return labelKey(labels), nil
}

func labelKey(labels []string) string {
	// This byte cannot occur in a UTF-8 label value.
	return strings.Join(labels, "\xff")
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }
