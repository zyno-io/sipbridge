package engine

import (
	"crypto/x509"
	"strings"
	"testing"

	"github.com/emiago/sipgo/sip"
)

func TestOutboundNetworkPeerTLSName(t *testing.T) {
	for _, tc := range []struct {
		name, uri, transport, want string
		proxy                      bool
	}{
		{"host", "sips:peer.example", "tls", "peer.example", false},
		{"ordinary literal proxy", "sips:192.0.2.1", "tls", "192.0.2.1", true},
		{"pinned IPv4", "sips:192.0.2.1;tls-server-name=peer.example", "tls", "peer.example", true},
		{"pinned IPv6", "sips:[2001:db8::1];tls-server-name=peer.example", "tls", "peer.example", true},
		{"cleartext", "sip:192.0.2.1;tls-server-name=peer.example", "tcp", "", true},
		{"direct target", "sips:192.0.2.1;tls-server-name=peer.example", "tls", "", false},
		{"unpinned proxy", "sips:other.example;tls-server-name=peer.example", "tls", "", true},
		{"invalid hostname", "sips:192.0.2.1;tls-server-name=bad..example", "tls", "", true},
		{"empty hostname", "sips:192.0.2.1;tls-server-name", "tls", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var uri sip.Uri
			if err := sip.ParseUri(tc.uri, &uri); err != nil {
				t.Fatal(err)
			}
			host, got, err := outboundNetworkPeer(uri, tc.transport, tc.proxy)
			if tc.want == "" {
				if err == nil {
					t.Fatalf("accepted invalid TLS authority %q", got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("TLS authority = %q, %v, want %q", got, err, tc.want)
			}
			if host != strings.Trim(uri.Host, "[]") {
				t.Fatalf("dial host = %q, want %q", host, uri.Host)
			}
			if got == "peer.example" {
				cert := &x509.Certificate{DNSNames: []string{"peer.example"}}
				if err := cert.VerifyHostname(got); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
