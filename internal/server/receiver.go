package server

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"syscall"
	"time"
)

// errReceiverAddress refuses the connection of a delivery to an address that is not public and that Allow does not name.
var errReceiverAddress = errors.New("server: the address of the receiver is not allowed")

// inside are the IPv4 addresses that are not public: this host, private and shared networks, link-local addresses, which
// hold the metadata service of a cloud, multicast, the ranges for documents and other reserved ranges, and the one public
// address that a cloud serves to its own machines only.
var inside = prefixes("0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
	"192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "192.168.0.0/16", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24",
	"224.0.0.0/4", "240.0.0.0/4", "168.63.129.16/32")

// global holds every public IPv6 address. Its ranges in special are for protocols, for documents, or carry an IPv4 address.
var (
	global  = netip.MustParsePrefix("2000::/3")
	special = prefixes("2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20")
)

// nat64 carries a public or an inside IPv4 address in its last 4 bytes, and a network without IPv4 reaches both there.
var nat64 = netip.MustParsePrefix("64:ff9b::/96")

func prefixes(texts ...string) []netip.Prefix {
	out := make([]netip.Prefix, len(texts))
	for i, text := range texts {
		out[i] = netip.MustParsePrefix(text)
	}
	return out
}

// carried is the IPv4 address that a carries, or a without its zone.
func carried(a netip.Addr) netip.Addr {
	a = a.Unmap().WithZone("")
	if nat64.Contains(a) {
		b := a.As16()
		return netip.AddrFrom4([4]byte(b[12:]))
	}
	return a
}

func receiverAllowed(a netip.Addr, allow []netip.Prefix) bool {
	a = a.Unmap().WithZone("")
	has := func(p netip.Prefix) bool { return p.Contains(a) }
	if slices.ContainsFunc(allow, has) {
		return true
	}
	if v4 := carried(a); v4 != a {
		return receiverAllowed(v4, allow)
	}
	if a.Is4() {
		return !slices.ContainsFunc(inside, has)
	}
	return global.Contains(a) && !slices.ContainsFunc(special, has)
}

// private are the networks that a receiver of AllowHosts may be in, and metadata the ranges in them where clouds have
// their metadata services.
var (
	private  = prefixes("10.0.0.0/8", "100.64.0.0/10", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
	metadata = prefixes("100.100.100.200/32", "fd00:42::/32", "fd00:c1::/32", "fd00:ec2::/32", "fd20:ce::/32")
)

// receiverRules names the receivers that are not public.
type receiverRules struct {
	allow []netip.Prefix
	// hosts are names in lower case, each alone or with a port.
	hosts map[string]bool
}

func newReceiverRules(allow []netip.Prefix, hosts []string) receiverRules {
	r := receiverRules{allow, map[string]bool{}}
	for _, h := range hosts {
		r.hosts[strings.ToLower(h)] = true
	}
	return r
}

// allowed reports whether a delivery to target, the host and port of its URL, may connect to the address a.
func (r receiverRules) allowed(target string, a netip.Addr) bool {
	if receiverAllowed(a, r.allow) {
		return true
	}
	host, port, err := net.SplitHostPort(strings.ToLower(target))
	host = strings.TrimSuffix(host, ".")
	if err != nil || !r.hosts[host] && !r.hosts[net.JoinHostPort(host, port)] {
		return false
	}
	a = carried(a)
	has := func(p netip.Prefix) bool { return p.Contains(a) }
	return slices.ContainsFunc(private, has) && !slices.ContainsFunc(metadata, has)
}

// receiverTransport connects to public addresses and to those that its rules allow. It checks the address of each
// connection, after the name is resolved, so a name that changes its address changes nothing. When the environment names
// a proxy for the request, the proxy makes the connection and its rules decide.
type receiverTransport struct{ direct, proxied http.RoundTripper }

func newReceiverTransport(rules receiverRules) receiverTransport {
	transport := func(check func(target, address string) error) *http.Transport {
		dial := func(ctx context.Context, network, target string) (net.Conn, error) {
			d := net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
			if check != nil {
				d.Control = func(_, address string, _ syscall.RawConn) error { return check(target, address) }
			}
			return d.DialContext(ctx, network, target)
		}
		return &http.Transport{DialContext: dial, ForceAttemptHTTP2: true, MaxIdleConns: 100, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second}
	}
	proxied := transport(nil)
	proxied.Proxy = http.ProxyFromEnvironment
	direct := transport(func(target, address string) error {
		at, err := netip.ParseAddrPort(address)
		if err != nil || !rules.allowed(target, at.Addr()) {
			return errReceiverAddress
		}
		return nil
	})
	return receiverTransport{direct, proxied}
}

func (t receiverTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if proxy, err := http.ProxyFromEnvironment(r); err != nil || proxy != nil {
		return t.proxied.RoundTrip(r)
	}
	return t.direct.RoundTrip(r)
}
