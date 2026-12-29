package server

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestADeliveryConnectsOnlyToPublicAndAllowedAddresses(t *testing.T) {
	t.Parallel()
	allow := prefixes("10.1.0.0/16")
	for address, want := range map[string]bool{
		"8.8.8.8": true, "2606:4700::1111": true, "64:ff9b::808:808": true, "10.1.2.3": true, "::ffff:10.1.2.3": true, "64:ff9b::a01:203": true,
		"10.2.0.1": false, "127.0.0.1": false, "::1": false, "::ffff:127.0.0.1": false, "::": false, "0.0.0.0": false, "169.254.169.254": false,
		"64:ff9b::a9fe:a9fe": false, "2002:a9fe:a9fe::1": false, "192.168.1.1": false, "172.31.0.1": false, "100.100.0.1": false, "fe80::1%eth0": false, "fd00:ec2::254": false, "255.255.255.255": false,
		"168.63.129.16": false, "192.0.2.1": false, "198.51.100.1": false, "203.0.113.1": false, "192.88.99.1": false,
		"2001:0:a9fe:a9fe::1": false, "::ffff:0:a9fe:a9fe": false, "2001:db8::1": false, "3fff::1": false, "100::1": false, "5f00::1": false, "4000::1": false,
	} {
		if got := receiverAllowed(netip.MustParseAddr(address), allow); got != want {
			t.Errorf("receiverAllowed(%s) = %v, want %v", address, got, want)
		}
	}
}

func TestADeliveryToAnAllowedHostConnectsToPrivateAddressesOnly(t *testing.T) {
	t.Parallel()
	rules := newReceiverRules(prefixes("169.254.1.0/24"), []string{"any.apps.local", "One.apps.local:8080"})
	for _, c := range []struct {
		target, address string
		want            bool
	}{
		{"any.apps.local:80", "10.2.0.1", true}, {"ANY.apps.local.:9000", "fd00::1", true}, {"one.apps.local:8080", "192.168.1.1", true},
		{"any.apps.local:80", "::ffff:172.16.0.1", true}, {"any.apps.local:80", "100.64.0.1", true}, {"any.apps.local:80", "8.8.8.8", true},
		{"any.apps.local:80", "169.254.1.1", true}, {"other.apps.local:80", "8.8.8.8", true},
		{"one.apps.local:80", "192.168.1.1", false}, {"other.apps.local:80", "10.2.0.1", false}, {"x.any.apps.local:80", "10.2.0.1", false}, {"10.2.0.1:80", "10.2.0.1", false},
		{"any.apps.local:80", "127.0.0.1", false}, {"any.apps.local:80", "::1", false}, {"any.apps.local:80", "0.0.0.0", false}, {"any.apps.local:80", "fe80::1", false},
		{"any.apps.local:80", "169.254.169.254", false}, {"any.apps.local:80", "64:ff9b::a9fe:a9fe", false}, {"any.apps.local:80", "100.100.100.200", false}, {"any.apps.local:80", "64:ff9b::6464:64c8", false},
		{"any.apps.local:80", "fd00:ec2::254", false}, {"any.apps.local:80", "fd20:ce::254", false}, {"any.apps.local:80", "fd00:ec2::23", false}, {"any.apps.local:80", "fd00:42::42", false}, {"any.apps.local:80", "fd00:c1::a9fe:a9fe", false}, {"any.apps.local:80", "168.63.129.16", false}, {"any.apps.local:80", "224.0.0.1", false},
	} {
		if got := rules.allowed(c.target, netip.MustParseAddr(c.address)); got != c.want {
			t.Errorf("a delivery to %s at %s: allowed = %v, want %v", c.target, c.address, got, c.want)
		}
	}
}

func TestADeliveryToALoopbackReceiverNeedsAnAllowedPrefix(t *testing.T) {
	t.Parallel()
	calls := 0
	receiver := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls++ }))
	defer receiver.Close()
	for _, c := range []struct {
		allow []netip.Prefix
		hosts []string
		http  *http.Client
		want  error
	}{{want: errReceiverAddress}, {http: &http.Client{Timeout: time.Minute}, want: errReceiverAddress}, {hosts: []string{"localhost"}, want: errReceiverAddress}, {allow: prefixes("127.0.0.0/8", "::1/128")}} {
		client := EventsConfig{Allow: c.allow, AllowHosts: c.hosts, HTTP: c.http}.withDefaults().HTTP
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, strings.Replace(receiver.URL, "127.0.0.1", "localhost", 1), nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if !errors.Is(err, c.want) {
			t.Errorf("a delivery with allow %v = %v, want %v", c.allow, err, c.want)
		}
		if err == nil {
			_ = resp.Body.Close()
		}
	}
	if calls != 1 {
		t.Errorf("the receiver got %d requests, want 1", calls)
	}
}
