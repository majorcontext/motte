package main

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	"github.com/majorcontext/motte/internal/gitpack"
)

type oracleWriter struct {
	repo, path string
	f          *os.File
	bw         *bufio.Writer
	sum        hash.Hash
	out        io.Writer
	zw         *zlib.Writer
	source     string
}

func newOracle(repo string, count int64) (*oracleWriter, error) {
	if err := exec.Command("git", "init", "-q", "--bare", repo).Run(); err != nil {
		return nil, err
	}
	o := &oracleWriter{repo: repo, path: filepath.Join(repo, "objects", "pack", "oracle.pack"), sum: sha1.New()}
	f, err := os.Create(o.path)
	if err != nil {
		return nil, err
	}
	o.f, o.bw = f, bufio.NewWriterSize(f, 1<<20)
	o.out = io.MultiWriter(o.bw, o.sum)
	o.zw = zlib.NewWriter(o.out)
	hdr := []byte("PACK\x00\x00\x00\x02\x00\x00\x00\x00")
	binary.BigEndian.PutUint32(hdr[8:], uint32(count))
	_, err = o.out.Write(hdr)
	return o, err
}

func (o *oracleWriter) add(kind gitpack.Type, body []byte) error {
	n := uint64(len(body))
	b := []byte{byte(kind)<<4 | byte(n&15)}
	for n >>= 4; n > 0; n >>= 7 {
		b[len(b)-1] |= 0x80
		b = append(b, byte(n&0x7f))
	}
	if _, err := o.out.Write(b); err != nil {
		return err
	}
	o.zw.Reset(o.out)
	if _, err := o.zw.Write(body); err != nil {
		return err
	}
	return o.zw.Close()
}

func (o *oracleWriter) withSource(repo string) *oracleWriter {
	o.source = repo
	return o
}

func (o *oracleWriter) check() (string, error) {
	if _, err := o.bw.Write(o.sum.Sum(nil)); err != nil {
		return "", err
	}
	if err := errorsJoin(o.bw.Flush(), o.f.Close()); err != nil {
		return "", err
	}
	if b, err := os.ReadFile(filepath.Join(o.source, "shallow")); err == nil {
		if err := os.WriteFile(filepath.Join(o.repo, "shallow"), b, 0o644); err != nil {
			return "", err
		}
	}
	if out, err := exec.Command("git", "-C", o.repo, "index-pack", "--strict", o.path).CombinedOutput(); err != nil {
		return "", fmt.Errorf("index-pack: %v: %s", err, out)
	}
	a, err1 := oidList(o.repo)
	b, err2 := oidList(o.source)
	if err := errorsJoin(err1, err2); err != nil {
		return "", err
	}
	if a != b {
		return "", fmt.Errorf("index-pack names differ from the source repository")
	}
	fa, fb := fsckFindings(o.repo), fsckFindings(o.source)
	if fa != fb {
		return "", fmt.Errorf("fsck --strict findings differ:\noracle:\n%s\nsource:\n%s", fa, fb)
	}
	return fmt.Sprintf("index-pack --strict ok, object names equal (sha256 %s), fsck --strict findings equal (%d lines)",
		a[:16], strings.Count(fa, "\n")), nil
}

func oidList(repo string) (string, error) {
	out, err := exec.Command("git", "-C", repo, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)").Output()
	if err != nil {
		return "", err
	}
	s := sha256.Sum256(out)
	return fmt.Sprintf("%x", s), nil
}

func fsckFindings(repo string) string {
	out, _ := exec.Command("git", "-C", repo, "fsck", "--strict", "--no-dangling", "--no-progress", "--no-reflogs").CombinedOutput()
	var keep []string
	for _, l := range strings.Split(string(out), "\n") {
		if l == "" || strings.HasPrefix(l, "missing ") || strings.HasPrefix(l, "broken link") ||
			strings.Contains(l, "is not a commit") || strings.HasPrefix(l, "notice:") || strings.HasPrefix(l, "Checking ") ||
			bytes.Contains([]byte(l), []byte("HEAD")) {
			continue
		}
		keep = append(keep, l)
	}
	sort.Strings(keep)
	return strings.Join(keep, "\n") + "\n"
}
