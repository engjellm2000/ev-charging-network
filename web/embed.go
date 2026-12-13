// Package web holds the dashboard, embedded into the binary.
package web

import (
	"embed"
	"io/fs"
	"mime"
)

//go:embed static
var files embed.FS

// FS serves the contents of static/ at the root.
var FS, _ = fs.Sub(files, "static")

func init() {
	// Not in every system's MIME table; browsers want it for the phone
	// view's install manifest.
	_ = mime.AddExtensionType(".webmanifest", "application/manifest+json")
}
