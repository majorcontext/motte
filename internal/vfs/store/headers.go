package store

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

// HeadersFileEnv names a file of "Name: value" lines that the daemon sends on every store request, so that a store
// behind a proxy that checks a header of its own can be reached. The file holds secrets, so no flag carries them.
const HeadersFileEnv = "MOTTE_VFS_HEADERS_FILE"

// ParseHeaders reads one "Name: value" header for each non-blank line.
func ParseHeaders(r io.Reader) (http.Header, error) {
	h := http.Header{}
	sc := bufio.NewScanner(r)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, ":")
		if name = strings.TrimSpace(name); !ok || name == "" {
			return nil, fmt.Errorf("line %d is not Name: value", n)
		}
		h.Add(name, strings.TrimSpace(value))
	}
	return h, sc.Err()
}

// HeadersFromEnv reads the file that HeadersFileEnv names. It returns nil when the variable is unset.
func HeadersFromEnv() (http.Header, error) {
	path := os.Getenv(HeadersFileEnv)
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", HeadersFileEnv, err)
	}
	defer f.Close()
	h, err := ParseHeaders(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", HeadersFileEnv, err)
	}
	return h, nil
}

// HeaderTransport returns rt with h added to every request that lacks those headers.
func HeaderTransport(rt http.RoundTripper, h http.Header) http.RoundTripper {
	if len(h) == 0 {
		return rt
	}
	return headerTransport{rt, h}
}

// headerTransport adds headers to a request that lacks them. A header that the request has, the grant above all,
// stays.
type headerTransport struct {
	rt http.RoundTripper
	h  http.Header
}

func (t headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for name, vs := range t.h {
		if _, set := r.Header[name]; !set {
			r.Header[name] = vs
		}
	}
	return t.rt.RoundTrip(r)
}
