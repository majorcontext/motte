package store

import (
	"io"
	"os"

	"github.com/majorcontext/motte/internal/gitpack"
)

func CreateLockedTempForTest(dir string) (*os.File, error) { return createLockedTemp(dir) }

func Publish(c *Cache, s gitpack.SHA, size int64, fill func(io.Writer) error) error {
	return c.publish(s, size, fill)
}
