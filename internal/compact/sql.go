package compact

import (
	_ "embed"
	"fmt"
	"regexp"
	"strings"
)

//go:embed hour.sql
var hourSQL string

//go:embed day.sql
var daySQL string

var placeholder = regexp.MustCompile(`\{\{(\w+)\}\}`)

// render fills {{name}} placeholders. {{out}} is left for writeParquet, and
// any other placeholder without a value is an error rather than bad SQL.
func render(sql string, values map[string]string) (string, error) {
	var missing []string
	out := placeholder.ReplaceAllStringFunc(sql, func(m string) string {
		name := m[2 : len(m)-2]
		if v, ok := values[name]; ok {
			return v
		}
		if name != "out" {
			missing = append(missing, name)
		}
		return m
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("sql template has no value for %s", strings.Join(missing, ", "))
	}
	return out, nil
}
