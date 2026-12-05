package layerrow

import "errors"

var ErrNotFound = errors.New("layerrow: no such layer")

// Row is a stored layer. Key and Base are set by a lookup of rows by base key, and Base also by a read of one key.
type Row struct {
	Key, Base    string
	Tree         string
	Files, Bytes int64
}
