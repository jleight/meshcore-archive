// Package sql holds the archive's view definitions, shared by sql/local.sql,
// the server's /setup.sql, and the web page.
package sql

import _ "embed"

// Views defines messages, packets and status over the files listed in the
// meshcore_files variable.
//
//go:embed views.sql
var Views string
