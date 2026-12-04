package fskit

import (
	"errors"
	"syscall"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

var codes = map[syscall.Errno]fskitwire.Code{
	syscall.ENOENT:       fskitwire.ENOENT,
	syscall.EEXIST:       fskitwire.EEXIST,
	syscall.ENOTDIR:      fskitwire.ENOTDIR,
	syscall.EISDIR:       fskitwire.EISDIR,
	syscall.ENOTEMPTY:    fskitwire.ENOTEMPTY,
	syscall.EINVAL:       fskitwire.EINVAL,
	syscall.ERANGE:       fskitwire.EINVAL,
	syscall.EACCES:       fskitwire.EACCES,
	syscall.EPERM:        fskitwire.EPERM,
	syscall.EROFS:        fskitwire.EROFS,
	syscall.EFBIG:        fskitwire.EFBIG,
	syscall.ENOSPC:       fskitwire.ENOSPC,
	syscall.ENAMETOOLONG: fskitwire.ENAMETOOLONG,
	syscall.ENOTSUP:      fskitwire.ENOTSUP,
	syscall.ENODATA:      fskitwire.ENODATA,
	syscall.EBUSY:        fskitwire.EBUSY,
	syscall.ESTALE:       fskitwire.ESTALE,
}

// failure maps an error of merged.FS to an answer. A closed store is EBUSY. Any other error that is no errno of
// the list is a store failure: EIO, with the control code in the message.
func failure(id uint64, err error) fskitwire.ErrAnswer {
	var e syscall.Errno
	if errors.Is(err, upperstore.ErrClosed) {
		return fail(id, fskitwire.EBUSY, err.Error())
	}
	if errors.As(err, &e) {
		if code, ok := codes[e]; ok {
			return fail(id, code, err.Error())
		}
		if e == syscall.EOPNOTSUPP {
			return fail(id, fskitwire.ENOTSUP, err.Error())
		}
	}
	return fail(id, fskitwire.EIO, string(ctl.StoreCode(err))+": "+err.Error())
}
