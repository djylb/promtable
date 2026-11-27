package promtable

import "strings"

var markdownHelpEscaper = strings.NewReplacer(
	"&", "&amp;", "<", "&lt;", ">", "&gt;", "|", "&#124;",
	"\r\n", "<br>", "\n", "<br>", "\r", "<br>",
	`\`, "&#92;", "`", "&#96;", "*", "&#42;", "_", "&#95;", "[", "&#91;", "]", "&#93;",
)

// Markdown returns a Markdown table of the definitions in registration order.
// It does not run collectors.
func (r *Registry) Markdown() string {
	var b strings.Builder
	b.WriteString("| Name | Type | Labels | Meaning |\n|---|---|---|---|\n")
	for _, d := range r.Definitions() {
		name := "`" + d.Name + "`"
		if d.Kind == KindHistogram {
			name += " (`_bucket`, `_sum`, `_count`)"
		}
		b.WriteString("| " + name + " | " + d.Kind.String() + " | " + strings.Join(d.Labels, ", ") + " | " + markdownHelpEscaper.Replace(d.Help) + " |\n")
	}
	return b.String()
}
