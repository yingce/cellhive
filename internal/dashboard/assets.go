//go:build cellhive_dashboard

package dashboard

import (
	"embed"
	"io/fs"
)

//go:embed dist
var bundle embed.FS

// Assets is the static React build served by the cell-agent admin listener.
func Assets() fs.FS {
	assets, err := fs.Sub(bundle, "dist")
	if err != nil {
		panic(err)
	}
	return assets
}
