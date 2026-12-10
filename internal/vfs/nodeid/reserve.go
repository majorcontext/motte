package nodeid

import "os"

// reserveByWrite extends the file to n bytes by writing zeros, which allocates the storage and reports a full disk as an
// error. A sparse extension would let a write through the mapping fail with SIGBUS.
func reserveByWrite(f *os.File, n int64) error {
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	zeros := make([]byte, 64<<10)
	for off := fi.Size(); off < n; {
		m := min(int64(len(zeros)), n-off)
		if _, err := f.WriteAt(zeros[:m], off); err != nil {
			return err
		}
		off += m
	}
	return nil
}
