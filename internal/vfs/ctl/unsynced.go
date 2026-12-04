package ctl

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const maxUnsynced = 4096

const UnsyncedFile = "unsynced"

func UnsyncedPath(upper string) string { return filepath.Join(filepath.Dir(upper), UnsyncedFile) }

type unsyncedAnswer struct {
	Unsynced []string `json:"unsynced"`
}

func validOpID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if c := id[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func (s *Server) unsynced(rq request) any {
	if s.UnsyncedFile == "" {
		return newFailure(CodeUnknownOp, "unknown op")
	}
	for _, id := range append(append([]string(nil), rq.Add...), rq.Remove...) {
		if !validOpID(id) {
			return invalid("unsynced holds an invalid operation id")
		}
	}
	s.unsyncedMu.Lock()
	defer s.unsyncedMu.Unlock()
	ids, err := readUnsynced(s.UnsyncedFile)
	if err != nil {
		return internal(err)
	}
	if rq.Clear || len(rq.Add) > 0 || len(rq.Remove) > 0 {
		if rq.Clear {
			ids = nil
		}
		ids = slices.DeleteFunc(ids, func(id string) bool { return slices.Contains(rq.Remove, id) })
		for _, id := range rq.Add {
			if !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
		if len(ids) > maxUnsynced {
			return invalid("unsynced would hold more than %d operations", maxUnsynced)
		}
		if err := writeUnsynced(s.UnsyncedFile, ids); err != nil {
			return internal(err)
		}
	}
	return unsyncedAnswer{nonNil(ids)}
}

func readUnsynced(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return strings.Fields(string(data)), nil
}

func writeUnsynced(path string, ids []string) error {
	dir := filepath.Dir(path)
	if len(ids) == 0 {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return syncDir(dir)
	}
	tmp := path + ".new"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(strings.Join(ids, "\n") + "\n")
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
