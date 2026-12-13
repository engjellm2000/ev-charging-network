// Package web holds the dashboard, embedded into the binary.
package web

import (
	"embed"
	"io/fs"
)

//go:embed static
var files embed.FS

// FS serves the contents of static/ at the root.
var FS, _ = fs.Sub(files, "static")
