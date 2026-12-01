// Package sql builds the scripts that define the archive's views: the view
// definitions in views.sql, preceded by the parts generated from the archive
// configuration. The server's /setup.sql and /views.sql, the web page and the
// `sql` subcommand all use them.
package sql

import (
	_ "embed"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jleight/meshcore-archive/internal/config"
)

//go:embed views.sql
var views string

// Views defines the macros and views over the files listed in the
// meshcore_files variable, which must be set first.
func Views(a *config.Archive) string {
	return configSQL(a) + "\n" + views
}

// Local is a whole setup script for an archive on a local disk or mount:
// dir is the directory holding messages/.
func Local(dir string, a *config.Archive) string {
	return fmt.Sprintf(`-- MeshCore archive views over %[1]s.

SET VARIABLE meshcore_files = (
    SELECT list(file ORDER BY file)
    FROM glob(%[2]s)
);

%[3]s`, dir, quote(strings.TrimRight(dir, "/")+"/messages/date=*/region=*/*.parquet"), Views(a))
}

// configSQL defines what views.sql takes from the configuration.
func configSQL(a *config.Archive) string {
	var b strings.Builder
	b.WriteString("-- Generated from the archive configuration.\n\n")

	b.WriteString("-- The time zone a region's observers keep their clocks in. Only used for\n")
	b.WriteString("-- timestamps that carry no offset.\n")
	b.WriteString("CREATE OR REPLACE MACRO mc_region_tz(region) AS")
	if len(a.RegionTimeZones) == 0 {
		fmt.Fprintf(&b, " %s;\n\n", quote(a.TimeZone))
	} else {
		b.WriteString("\n    CASE region")
		for _, region := range slices.Sorted(maps.Keys(a.RegionTimeZones)) {
			fmt.Fprintf(&b, "\n        WHEN %s THEN %s", quote(region), quote(a.RegionTimeZones[region]))
		}
		fmt.Fprintf(&b, "\n        ELSE %s\n    END;\n\n", quote(a.TimeZone))
	}

	b.WriteString("-- Known channels by their one-byte hash. An unknown channel can share a\n")
	b.WriteString("-- hash with one of these, so a name is likely rather than certain. Channels\n")
	b.WriteString("-- that share a hash share a row: name joins them, names lists them, and\n")
	b.WriteString("-- keys lists their keys in hex (NULL where a private key isn't published).\n")
	b.WriteString("CREATE OR REPLACE VIEW channels AS\nSELECT * FROM (VALUES")
	for i, c := range a.ChannelNames() {
		if i > 0 {
			b.WriteString(",")
		}
		names := make([]string, len(c.Names))
		keys := make([]string, len(c.Keys))
		for j := range c.Names {
			names[j] = quote(c.Names[j])
			keys[j] = "NULL"
			if c.Keys[j] != "" {
				keys[j] = quote(c.Keys[j])
			}
		}
		fmt.Fprintf(&b, "\n    (%s, %s, [%s], [%s]::VARCHAR[])",
			quote(c.Hash), quote(strings.Join(c.Names, " or ")), strings.Join(names, ", "), strings.Join(keys, ", "))
	}
	b.WriteString("\n) t(channel_hash, name, names, keys);\n")
	return b.String()
}

// quote is a SQL string literal.
func quote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
