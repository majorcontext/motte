package layerrow

import "errors"

var ErrNotFound = errors.New("layerrow: no such layer")

type Row struct {
	Tree         string
	Files, Bytes int64
}
