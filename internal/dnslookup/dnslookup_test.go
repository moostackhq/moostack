package dnslookup_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"

	"github.com/moostackhq/moostack/internal/dnslookup"
)

func mustName(t testing.TB, s string) dnsmessage.Name {
	t.Helper()
	if !strings.HasSuffix(s, ".") {
		s += "."
	}
	n, err := dnsmessage.NewName(s)
	if err != nil {
		t.Fatalf("dnsmessage.NewName(%q): %v", s, err)
	}
	return n
}

func aRecord(t testing.TB, name, ip string) dnsmessage.Resource {
	t.Helper()
	return dnsmessage.Resource{
		Header: dnsmessage.ResourceHeader{
			Name:  mustName(t, name),
			Type:  dnsmessage.TypeA,
			Class: dnsmessage.ClassINET,
			TTL:   60,
		},
		Body: &dnsmessage.AResource{A: netip.MustParseAddr(ip).As4()},
	}
}

func aaaaRecord(t testing.TB, name, ip string) dnsmessage.Resource {
	t.Helper()
	return dnsmessage.Resource{
		Header: dnsmessage.ResourceHeader{
			Name:  mustName(t, name),
			Type:  dnsmessage.TypeAAAA,
			Class: dnsmessage.ClassINET,
			TTL:   60,
		},
		Body: &dnsmessage.AAAAResource{AAAA: netip.MustParseAddr(ip).As16()},
	}
}

func nsRecord(t testing.TB, zone, ns string) dnsmessage.Resource {
	t.Helper()
	return dnsmessage.Resource{
		Header: dnsmessage.ResourceHeader{
			Name:  mustName(t, zone),
			Type:  dnsmessage.TypeNS,
			Class: dnsmessage.ClassINET,
			TTL:   300,
		},
		Body: &dnsmessage.NSResource{NS: mustName(t, ns)},
	}
}

func cnameRecord(t testing.TB, name, target string) dnsmessage.Resource {
	t.Helper()
	return dnsmessage.Resource{
		Header: dnsmessage.ResourceHeader{
			Name:  mustName(t, name),
			Type:  dnsmessage.TypeCNAME,
			Class: dnsmessage.ClassINET,
			TTL:   60,
		},
		Body: &dnsmessage.CNAMEResource{CNAME: mustName(t, target)},
	}
}

func TestTopDownIterativeWalkResolvesAAndAAAAWithRDZero(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	tldIP := netip.MustParseAddr("192.5.6.30")
	authIP := netip.MustParseAddr("198.51.100.53")

	var seenRD []bool
	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			seenRD = append(seenRD, q.Header.RecursionDesired)
			question := q.Questions[0]
			resp := dnsmessage.Message{
				Header: dnsmessage.Header{
					ID:       q.Header.ID,
					Response: true,
				},
				Questions: q.Questions,
			}
			switch server {
			case rootIP:
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "com.", "a.gtld-servers.net.")}
				resp.Additionals = []dnsmessage.Resource{aRecord(t, "a.gtld-servers.net.", tldIP.String())}
				return resp, nil
			case tldIP:
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
				resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.example.com.", authIP.String())}
				return resp, nil
			case authIP:
				resp.Header.Authoritative = true
				switch question.Type {
				case dnsmessage.TypeA:
					resp.Answers = []dnsmessage.Resource{aRecord(t, "console.c1.example.com.", "192.0.2.10")}
				case dnsmessage.TypeAAAA:
					resp.Answers = []dnsmessage.Resource{aaaaRecord(t, "console.c1.example.com.", "2001:db8::10")}
				}
				return resp, nil
			default:
				return dnsmessage.Message{}, fmt.Errorf("unexpected server %s", server)
			}
		},
		LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
			t.Fatal("local lookup should not be called when authoritative lookup succeeds")
			return nil, nil
		},
	}

	got, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	want := []netip.Addr{netip.MustParseAddr("192.0.2.10"), netip.MustParseAddr("2001:db8::10")}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if len(seenRD) == 0 {
		t.Fatal("expected at least one DNS exchange")
	}
	for i, rd := range seenRD {
		if rd {
			t.Errorf("exchange %d had RD=1, want RD=0 for authoritative walk", i)
		}
	}
}

func TestOutOfBailiwickNameserversAndSubzoneDelegation(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	comIP := netip.MustParseAddr("192.5.6.30")
	netIP := netip.MustParseAddr("192.5.6.31")
	dnsProviderIP := netip.MustParseAddr("198.51.100.1")
	parentZoneIP := netip.MustParseAddr("198.51.100.2")
	subzoneIP := netip.MustParseAddr("198.51.100.3")

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			name := strings.ToLower(q.Questions[0].Name.String())
			qtype := q.Questions[0].Type
			resp := dnsmessage.Message{
				Header:    dnsmessage.Header{ID: q.Header.ID, Response: true},
				Questions: q.Questions,
			}
			switch server {
			case rootIP:
				if strings.HasSuffix(name, ".net.") {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "net.", "a.gtld-servers.net.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "a.gtld-servers.net.", netIP.String())}
					return resp, nil
				}
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "com.", "a.gtld-servers.net.")}
				resp.Additionals = []dnsmessage.Resource{aRecord(t, "a.gtld-servers.net.", comIP.String())}
				return resp, nil
			case comIP:
				// Out-of-bailiwick NS: no glue provided!
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.dnsprovider.net.")}
				return resp, nil
			case netIP:
				if strings.HasSuffix(name, "subprovider.net.") {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "subprovider.net.", "ns1.subprovider.net.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.subprovider.net.", dnsProviderIP.String())}
					return resp, nil
				}
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "dnsprovider.net.", "ns1.dnsprovider.net.")}
				resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.dnsprovider.net.", dnsProviderIP.String())}
				return resp, nil
			case dnsProviderIP:
				resp.Header.Authoritative = true
				if name == "ns1.dnsprovider.net." && qtype == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{aRecord(t, "ns1.dnsprovider.net.", parentZoneIP.String())}
				}
				if name == "ns1.subprovider.net." && qtype == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{aRecord(t, "ns1.subprovider.net.", subzoneIP.String())}
				}
				return resp, nil
			case parentZoneIP:
				// Freshly delegated subzone c1.example.com. with out-of-bailiwick NS.
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "c1.example.com.", "ns1.subprovider.net.")}
				return resp, nil
			case subzoneIP:
				resp.Header.Authoritative = true
				if name == "console.c1.example.com." && qtype == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{aRecord(t, "console.c1.example.com.", "203.0.113.42")}
				}
				return resp, nil
			default:
				return dnsmessage.Message{}, fmt.Errorf("unexpected server %s for %s", server, name)
			}
		},
		LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
			t.Fatal("unexpected local lookup")
			return nil, nil
		},
	}

	got, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	want := []netip.Addr{netip.MustParseAddr("203.0.113.42")}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestGluelessNameserverCycleFailsWithoutInfiniteRecursion(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	tldIP := netip.MustParseAddr("192.5.6.30")

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			resp := dnsmessage.Message{
				Header:    dnsmessage.Header{ID: q.Header.ID, Response: true},
				Questions: q.Questions,
			}
			switch server {
			case rootIP:
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "com.", "a.gtld-servers.net.")}
				resp.Additionals = []dnsmessage.Resource{aRecord(t, "a.gtld-servers.net.", tldIP.String())}
				return resp, nil
			case tldIP:
				// Cyclic glue-less referral: example.com -> ns1.example.com without glue.
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
				return resp, nil
			default:
				return dnsmessage.Message{}, fmt.Errorf("unexpected server %s", server)
			}
		},
		LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
			return nil, dnslookup.ErrNotFound
		},
	}

	_, err := r.Lookup(t.Context(), "console.example.com", dnslookup.Options{})
	if err == nil {
		t.Fatal("expected error for cyclic glue-less nameserver referral")
	}
}

func TestMultiNSAgreementQueriesInParallelAndToleratesUnreachableNS(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	ns1IP := netip.MustParseAddr("198.51.100.1")
	ns2IP := netip.MustParseAddr("198.51.100.2")
	ns3IP := netip.MustParseAddr("198.51.100.3")

	var mu sync.Mutex
	queried := map[netip.Addr]int{}
	// Release ns1 and ns2 only once both have been reached to prove parallelism.
	ns1Arrived := make(chan struct{})
	ns2Arrived := make(chan struct{})
	var once1, once2 sync.Once

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(ctx context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			mu.Lock()
			queried[server]++
			mu.Unlock()
			qtype := q.Questions[0].Type
			resp := dnsmessage.Message{
				Header:    dnsmessage.Header{ID: q.Header.ID, Response: true},
				Questions: q.Questions,
			}
			switch server {
			case rootIP:
				resp.Authorities = []dnsmessage.Resource{
					nsRecord(t, "example.com.", "ns1.example.com."),
					nsRecord(t, "example.com.", "ns2.example.com."),
					nsRecord(t, "example.com.", "ns3.example.com."),
				}
				resp.Additionals = []dnsmessage.Resource{
					aRecord(t, "ns1.example.com.", ns1IP.String()),
					aRecord(t, "ns2.example.com.", ns2IP.String()),
					aRecord(t, "ns3.example.com.", ns3IP.String()),
				}
				return resp, nil
			case ns1IP:
				if qtype == dnsmessage.TypeAAAA {
					once1.Do(func() { close(ns1Arrived) })
					select {
					case <-ns2Arrived:
					case <-ctx.Done():
						return dnsmessage.Message{}, ctx.Err()
					}
				}
				resp.Header.Authoritative = true
				if qtype == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{
						aRecord(t, "console.example.com.", "192.0.2.20"),
						aRecord(t, "console.example.com.", "192.0.2.10"),
					}
				}
				return resp, nil
			case ns2IP:
				if qtype == dnsmessage.TypeAAAA {
					once2.Do(func() { close(ns2Arrived) })
					select {
					case <-ns1Arrived:
					case <-ctx.Done():
						return dnsmessage.Message{}, ctx.Err()
					}
				}
				resp.Header.Authoritative = true
				if qtype == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{
						aRecord(t, "console.example.com.", "192.0.2.10"),
						aRecord(t, "console.example.com.", "192.0.2.20"),
					}
				}
				return resp, nil
			case ns3IP:
				return dnsmessage.Message{}, errors.New("i/o timeout")
			default:
				return dnsmessage.Message{}, fmt.Errorf("unexpected server %s", server)
			}
		},
		LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
			t.Fatal("unexpected local lookup")
			return nil, nil
		},
	}

	got, err := r.Lookup(t.Context(), "console.example.com", dnslookup.Options{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	want := []netip.Addr{netip.MustParseAddr("192.0.2.10"), netip.MustParseAddr("192.0.2.20")}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, ip := range []netip.Addr{ns1IP, ns2IP, ns3IP} {
		if queried[ip] == 0 {
			t.Errorf("nameserver %s was never queried", ip)
		}
	}
}

func TestMultiNSDisagreementFailsFastWithDiagnostic(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		ns2Reply func(t *testing.T, q dnsmessage.Message) dnsmessage.Message
		wantNS2  string
	}{
		{
			name: "different IPs",
			ns2Reply: func(t *testing.T, q dnsmessage.Message) dnsmessage.Message {
				resp := dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true},
					Questions: q.Questions,
				}
				if q.Questions[0].Type == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{aRecord(t, "console.example.com.", "198.51.100.99")}
				}
				return resp
			},
			wantNS2: "ns2.example.com: 198.51.100.99",
		},
		{
			name: "one has record one returns NXDOMAIN",
			ns2Reply: func(t *testing.T, q dnsmessage.Message) dnsmessage.Message {
				return dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true, RCode: dnsmessage.RCodeNameError},
					Questions: q.Questions,
				}
			},
			wantNS2: "ns2.example.com: not found",
		},
		{
			name: "one has record one returns NODATA",
			ns2Reply: func(t *testing.T, q dnsmessage.Message) dnsmessage.Message {
				return dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true, RCode: dnsmessage.RCodeSuccess},
					Questions: q.Questions,
				}
			},
			wantNS2: "ns2.example.com: not found",
		},
		{
			name: "one has record one returns CNAME",
			ns2Reply: func(t *testing.T, q dnsmessage.Message) dnsmessage.Message {
				return dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true, RCode: dnsmessage.RCodeSuccess},
					Questions: q.Questions,
					Answers:   []dnsmessage.Resource{cnameRecord(t, "console.example.com.", "lb.other.net.")},
				}
			},
			wantNS2: "ns2.example.com: CNAME lb.other.net",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rootIP := netip.MustParseAddr("198.41.0.4")
			ns1IP := netip.MustParseAddr("198.51.100.1")
			ns2IP := netip.MustParseAddr("198.51.100.2")

			r := &dnslookup.Resolver{
				Roots: []netip.Addr{rootIP},
				Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
					switch server {
					case rootIP:
						return dnsmessage.Message{
							Header:    dnsmessage.Header{ID: q.Header.ID, Response: true},
							Questions: q.Questions,
							Authorities: []dnsmessage.Resource{
								nsRecord(t, "example.com.", "ns1.example.com."),
								nsRecord(t, "example.com.", "ns2.example.com."),
							},
							Additionals: []dnsmessage.Resource{
								aRecord(t, "ns1.example.com.", ns1IP.String()),
								aRecord(t, "ns2.example.com.", ns2IP.String()),
							},
						}, nil
					case ns1IP:
						resp := dnsmessage.Message{
							Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true},
							Questions: q.Questions,
						}
						if q.Questions[0].Type == dnsmessage.TypeA {
							resp.Answers = []dnsmessage.Resource{aRecord(t, "console.example.com.", "192.0.2.10")}
						}
						return resp, nil
					case ns2IP:
						return tc.ns2Reply(t, q), nil
					default:
						return dnsmessage.Message{}, fmt.Errorf("unexpected server %s", server)
					}
				},
				LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
					t.Fatal("must not fall back to local lookup on NS disagreement")
					return nil, nil
				},
			}

			_, err := r.Lookup(t.Context(), "console.example.com", dnslookup.Options{})
			var disagree *dnslookup.DisagreementError
			if !errors.As(err, &disagree) {
				t.Fatalf("got %v, want *DisagreementError", err)
			}
			msg := err.Error()
			for _, want := range []string{"ns1.example.com: 192.0.2.10", tc.wantNS2, "propagation"} {
				if !strings.Contains(msg, want) {
					t.Errorf("error %q missing %q", msg, want)
				}
			}
		})
	}
}

func TestCrossZoneCNAMEChasingAndDisagreement(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	exampleNS := netip.MustParseAddr("198.51.100.1")
	otherNS := netip.MustParseAddr("198.51.100.2")

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			name := strings.ToLower(q.Questions[0].Name.String())
			qtype := q.Questions[0].Type
			resp := dnsmessage.Message{
				Header:    dnsmessage.Header{ID: q.Header.ID, Response: true},
				Questions: q.Questions,
			}
			switch server {
			case rootIP:
				if strings.HasSuffix(name, ".net.") {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "other.net.", "ns1.other.net.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.other.net.", otherNS.String())}
					return resp, nil
				}
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
				resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.example.com.", exampleNS.String())}
				return resp, nil
			case exampleNS:
				resp.Header.Authoritative = true
				// Cross-zone CNAME: authoritative NS for example.com has no A/AAAA for lb.other.net.
				if name == "console.c1.example.com." {
					resp.Answers = []dnsmessage.Resource{cnameRecord(t, "console.c1.example.com.", "lb.other.net.")}
				}
				return resp, nil
			case otherNS:
				resp.Header.Authoritative = true
				if name == "lb.other.net." {
					switch qtype {
					case dnsmessage.TypeA:
						resp.Answers = []dnsmessage.Resource{aRecord(t, "lb.other.net.", "203.0.113.5")}
					case dnsmessage.TypeAAAA:
						resp.Answers = []dnsmessage.Resource{aaaaRecord(t, "lb.other.net.", "2001:db8::5")}
					}
				}
				return resp, nil
			default:
				return dnsmessage.Message{}, fmt.Errorf("unexpected server %s", server)
			}
		},
		LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
			t.Fatal("unexpected local lookup")
			return nil, nil
		},
	}

	got, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	want := []netip.Addr{netip.MustParseAddr("203.0.113.5"), netip.MustParseAddr("2001:db8::5")}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestSameZoneBundledAndMinimalCNAMEAgree(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	ns1IP := netip.MustParseAddr("198.51.100.1")
	ns2IP := netip.MustParseAddr("198.51.100.2")

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			name := strings.ToLower(q.Questions[0].Name.String())
			resp := dnsmessage.Message{
				Header:    dnsmessage.Header{ID: q.Header.ID, Response: true},
				Questions: q.Questions,
			}
			switch server {
			case rootIP:
				resp.Authorities = []dnsmessage.Resource{
					nsRecord(t, "example.com.", "ns1.example.com."),
					nsRecord(t, "example.com.", "ns2.example.com."),
				}
				resp.Additionals = []dnsmessage.Resource{
					aRecord(t, "ns1.example.com.", ns1IP.String()),
					aRecord(t, "ns2.example.com.", ns2IP.String()),
				}
				return resp, nil
			case ns1IP:
				resp.Header.Authoritative = true
				if name == "console.example.com." {
					// ns1 bundles the target's A record alongside the CNAME.
					resp.Answers = []dnsmessage.Resource{cnameRecord(t, "console.example.com.", "edge.example.com.")}
					if q.Questions[0].Type == dnsmessage.TypeA {
						resp.Answers = append(resp.Answers, aRecord(t, "edge.example.com.", "192.0.2.55"))
					}
				} else if name == "edge.example.com." && q.Questions[0].Type == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{aRecord(t, "edge.example.com.", "192.0.2.55")}
				}
				return resp, nil
			case ns2IP:
				resp.Header.Authoritative = true
				if name == "console.example.com." {
					// ns2 returns a minimal CNAME-only answer without bundling A.
					resp.Answers = []dnsmessage.Resource{cnameRecord(t, "console.example.com.", "edge.example.com.")}
				} else if name == "edge.example.com." && q.Questions[0].Type == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{aRecord(t, "edge.example.com.", "192.0.2.55")}
				}
				return resp, nil
			default:
				return dnsmessage.Message{}, fmt.Errorf("unexpected server %s", server)
			}
		},
	}

	got, err := r.Lookup(t.Context(), "console.example.com", dnslookup.Options{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	want := []netip.Addr{netip.MustParseAddr("192.0.2.55")}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestCNAMECycleAndHopLimitFail(t *testing.T) {
	t.Parallel()

	t.Run("cycle", func(t *testing.T) {
		t.Parallel()
		rootIP := netip.MustParseAddr("198.41.0.4")
		authIP := netip.MustParseAddr("198.51.100.1")
		r := &dnslookup.Resolver{
			Roots: []netip.Addr{rootIP},
			Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
				name := strings.ToLower(q.Questions[0].Name.String())
				resp := dnsmessage.Message{Header: dnsmessage.Header{ID: q.Header.ID, Response: true}, Questions: q.Questions}
				if server == rootIP {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.example.com.", authIP.String())}
					return resp, nil
				}
				resp.Header.Authoritative = true
				if name == "a.example.com." {
					resp.Answers = []dnsmessage.Resource{cnameRecord(t, "a.example.com.", "b.example.com.")}
				} else {
					resp.Answers = []dnsmessage.Resource{cnameRecord(t, "b.example.com.", "a.example.com.")}
				}
				return resp, nil
			},
			LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
				t.Fatal("must not fall back to local lookup on CNAME cycle")
				return nil, nil
			},
		}
		_, err := r.Lookup(t.Context(), "a.example.com", dnslookup.Options{})
		if err == nil || !strings.Contains(err.Error(), "cycle") {
			t.Fatalf("got %v, want CNAME cycle error", err)
		}
	})

	t.Run("hop limit", func(t *testing.T) {
		t.Parallel()
		rootIP := netip.MustParseAddr("198.41.0.4")
		authIP := netip.MustParseAddr("198.51.100.1")
		r := &dnslookup.Resolver{
			Roots: []netip.Addr{rootIP},
			Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
				name := strings.ToLower(q.Questions[0].Name.String())
				resp := dnsmessage.Message{Header: dnsmessage.Header{ID: q.Header.ID, Response: true}, Questions: q.Questions}
				if server == rootIP {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.example.com.", authIP.String())}
					return resp, nil
				}
				resp.Header.Authoritative = true
				var hop int
				fmt.Sscanf(name, "h%d.example.com.", &hop)
				next := fmt.Sprintf("h%d.example.com.", hop+1)
				resp.Answers = []dnsmessage.Resource{cnameRecord(t, name, next)}
				return resp, nil
			},
			LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
				t.Fatal("must not fall back to local lookup on CNAME hop limit")
				return nil, nil
			},
		}
		_, err := r.Lookup(t.Context(), "h0.example.com", dnslookup.Options{})
		if err == nil || !strings.Contains(err.Error(), "CNAME") {
			t.Fatalf("got %v, want CNAME hop limit error", err)
		}
	})
}

func startLoopbackDNS(t testing.TB, udpHandler func(dnsmessage.Message) (dnsmessage.Message, bool), tcpHandler func(dnsmessage.Message) dnsmessage.Message) netip.AddrPort {
	t.Helper()
	var pc net.PacketConn
	var ln net.Listener
	var port int
	for attempt := 0; attempt < 20; attempt++ {
		var err error
		ln, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("tcp listen: %v", err)
		}
		port = ln.Addr().(*net.TCPAddr).Port
		pc, err = net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", port))
		if err == nil {
			break
		}
		ln.Close()
		ln = nil
	}
	if ln == nil || pc == nil {
		t.Fatal("failed to bind matching loopback UDP and TCP port")
	}
	t.Cleanup(func() {
		pc.Close()
		ln.Close()
	})

	go func() {
		buf := make([]byte, 4096)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			var q dnsmessage.Message
			if err := q.Unpack(buf[:n]); err != nil {
				continue
			}
			if udpHandler == nil {
				continue
			}
			resp, send := udpHandler(q)
			if !send {
				continue
			}
			wire, err := resp.Pack()
			if err != nil {
				continue
			}
			pc.WriteTo(wire, addr)
		}
	}()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				var lenBuf [2]byte
				if _, err := io.ReadFull(c, lenBuf[:]); err != nil {
					return
				}
				n := binary.BigEndian.Uint16(lenBuf[:])
				reqBuf := make([]byte, n)
				if _, err := io.ReadFull(c, reqBuf); err != nil {
					return
				}
				var q dnsmessage.Message
				if err := q.Unpack(reqBuf); err != nil {
					return
				}
				if tcpHandler == nil {
					return
				}
				resp := tcpHandler(q)
				wire, err := resp.Pack()
				if err != nil {
					return
				}
				binary.BigEndian.PutUint16(lenBuf[:], uint16(len(wire)))
				c.Write(lenBuf[:])
				c.Write(wire)
			}(conn)
		}
	}()

	return netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(port))
}

func TestExchangeUDPAndTCPFallback(t *testing.T) {
	t.Parallel()

	query := dnsmessage.Message{
		Header: dnsmessage.Header{ID: 0x1234, RecursionDesired: false},
		Questions: []dnsmessage.Question{{
			Name:  mustName(t, "console.example.com."),
			Type:  dnsmessage.TypeA,
			Class: dnsmessage.ClassINET,
		}},
	}

	t.Run("normal UDP", func(t *testing.T) {
		t.Parallel()
		var tcpCalls atomic.Int32
		addr := startLoopbackDNS(t,
			func(q dnsmessage.Message) (dnsmessage.Message, bool) {
				return dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true},
					Questions: q.Questions,
					Answers:   []dnsmessage.Resource{aRecord(t, "console.example.com.", "192.0.2.10")},
				}, true
			},
			func(q dnsmessage.Message) dnsmessage.Message {
				tcpCalls.Add(1)
				return dnsmessage.Message{}
			},
		)
		resp, err := dnslookup.Exchange(t.Context(), addr, query)
		if err != nil {
			t.Fatalf("Exchange: %v", err)
		}
		if len(resp.Answers) != 1 || tcpCalls.Load() != 0 {
			t.Errorf("answers=%d tcpCalls=%d, want 1 answer over UDP alone", len(resp.Answers), tcpCalls.Load())
		}
	})

	t.Run("TC=1 falls back to TCP", func(t *testing.T) {
		t.Parallel()
		var tcpCalls atomic.Int32
		addr := startLoopbackDNS(t,
			func(q dnsmessage.Message) (dnsmessage.Message, bool) {
				return dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Truncated: true},
					Questions: q.Questions,
				}, true
			},
			func(q dnsmessage.Message) dnsmessage.Message {
				tcpCalls.Add(1)
				return dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true},
					Questions: q.Questions,
					Answers:   []dnsmessage.Resource{aRecord(t, "console.example.com.", "192.0.2.11")},
				}
			},
		)
		resp, err := dnslookup.Exchange(t.Context(), addr, query)
		if err != nil {
			t.Fatalf("Exchange: %v", err)
		}
		if len(resp.Answers) != 1 || tcpCalls.Load() != 1 {
			t.Errorf("answers=%d tcpCalls=%d, want 1 answer via TCP fallback", len(resp.Answers), tcpCalls.Load())
		}
	})

	t.Run("UDP timeout falls back to TCP", func(t *testing.T) {
		t.Parallel()
		var tcpCalls atomic.Int32
		addr := startLoopbackDNS(t,
			func(q dnsmessage.Message) (dnsmessage.Message, bool) {
				// Drop UDP silently.
				return dnsmessage.Message{}, false
			},
			func(q dnsmessage.Message) dnsmessage.Message {
				tcpCalls.Add(1)
				return dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true},
					Questions: q.Questions,
					Answers:   []dnsmessage.Resource{aRecord(t, "console.example.com.", "192.0.2.12")},
				}
			},
		)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		resp, err := dnslookup.Exchange(ctx, addr, query)
		if err != nil {
			t.Fatalf("Exchange: %v", err)
		}
		if len(resp.Answers) != 1 || tcpCalls.Load() != 1 {
			t.Errorf("answers=%d tcpCalls=%d, want 1 answer via TCP fallback", len(resp.Answers), tcpCalls.Load())
		}
	})
}

func startFakeDoH(t testing.TB, handler func(q dnsmessage.Message) (dnsmessage.Message, int)) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/dns-message" {
			http.Error(w, "bad content-type "+ct, http.StatusUnsupportedMediaType)
			return
		}
		if accept := r.Header.Get("Accept"); accept != "application/dns-message" {
			http.Error(w, "bad accept "+accept, http.StatusNotAcceptable)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var q dnsmessage.Message
		if err := q.Unpack(body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if q.Header.ID != 0 {
			http.Error(w, fmt.Sprintf("RFC 8484 requires ID=0, got %d", q.Header.ID), http.StatusBadRequest)
			return
		}
		if !q.Header.RecursionDesired {
			http.Error(w, "DoH recursive query requires RD=1", http.StatusBadRequest)
			return
		}
		resp, status := handler(q)
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		wire, err := resp.Pack()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/dns-message")
		w.Write(wire)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestPort53BlockedFallsBackToRFC8484DoH(t *testing.T) {
	t.Parallel()

	t.Run("resolves via first DoH endpoint", func(t *testing.T) {
		t.Parallel()
		doh := startFakeDoH(t, func(q dnsmessage.Message) (dnsmessage.Message, int) {
			resp := dnsmessage.Message{
				Header:    dnsmessage.Header{ID: 0, Response: true, RecursionAvailable: true},
				Questions: q.Questions,
			}
			switch q.Questions[0].Type {
			case dnsmessage.TypeA:
				resp.Answers = []dnsmessage.Resource{
					cnameRecord(t, "console.c1.example.com.", "lb.other.net."),
					aRecord(t, "lb.other.net.", "192.0.2.77"),
				}
			case dnsmessage.TypeAAAA:
				resp.Answers = []dnsmessage.Resource{
					cnameRecord(t, "console.c1.example.com.", "lb.other.net."),
					aaaaRecord(t, "lb.other.net.", "2001:db8::77"),
				}
			}
			return resp, http.StatusOK
		})

		r := &dnslookup.Resolver{
			Roots: []netip.Addr{netip.MustParseAddr("198.41.0.4")},
			Exchange: func(context.Context, netip.Addr, dnsmessage.Message) (dnsmessage.Message, error) {
				return dnsmessage.Message{}, errors.New("i/o timeout")
			},
			DoHEndpoints: []string{doh.URL},
			DoHClient:    doh.Client(),
			LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
				t.Fatal("unexpected local lookup")
				return nil, nil
			},
		}

		got, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{})
		if err != nil {
			t.Fatalf("Lookup: %v", err)
		}
		want := []netip.Addr{netip.MustParseAddr("192.0.2.77"), netip.MustParseAddr("2001:db8::77")}
		if !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})

	t.Run("falls through to second DoH endpoint on error or NXDOMAIN", func(t *testing.T) {
		t.Parallel()
		doh1 := startFakeDoH(t, func(q dnsmessage.Message) (dnsmessage.Message, int) {
			return dnsmessage.Message{
				Header:    dnsmessage.Header{ID: 0, Response: true, RCode: dnsmessage.RCodeNameError},
				Questions: q.Questions,
			}, http.StatusOK
		})
		doh2 := startFakeDoH(t, func(q dnsmessage.Message) (dnsmessage.Message, int) {
			resp := dnsmessage.Message{
				Header:    dnsmessage.Header{ID: 0, Response: true},
				Questions: q.Questions,
			}
			if q.Questions[0].Type == dnsmessage.TypeA {
				resp.Answers = []dnsmessage.Resource{aRecord(t, "console.c1.example.com.", "192.0.2.88")}
			}
			return resp, http.StatusOK
		})
		// Reuse a shared HTTP client that trusts both test servers? Each httptest server
		// has its own cert; use a single mux serving two paths on one TLS server.
		var calls1, calls2 atomic.Int32
		mux := http.NewServeMux()
		mux.HandleFunc("/one", func(w http.ResponseWriter, req *http.Request) {
			calls1.Add(1)
			doh1.Config.Handler.ServeHTTP(w, req)
		})
		mux.HandleFunc("/two", func(w http.ResponseWriter, req *http.Request) {
			calls2.Add(1)
			doh2.Config.Handler.ServeHTTP(w, req)
		})
		srv := httptest.NewTLSServer(mux)
		t.Cleanup(srv.Close)

		r := &dnslookup.Resolver{
			Roots: []netip.Addr{netip.MustParseAddr("198.41.0.4")},
			Exchange: func(context.Context, netip.Addr, dnsmessage.Message) (dnsmessage.Message, error) {
				return dnsmessage.Message{}, errors.New("network is unreachable")
			},
			DoHEndpoints: []string{srv.URL + "/one", srv.URL + "/two"},
			DoHClient:    srv.Client(),
			LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
				t.Fatal("unexpected local lookup")
				return nil, nil
			},
		}

		got, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{})
		if err != nil {
			t.Fatalf("Lookup: %v", err)
		}
		if want := []netip.Addr{netip.MustParseAddr("192.0.2.88")}; !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
		if calls1.Load() == 0 || calls2.Load() == 0 {
			t.Errorf("expected both DoH endpoints to be queried, got calls1=%d calls2=%d", calls1.Load(), calls2.Load())
		}
	})
}

func TestPrivateAndSplitHorizonFallback(t *testing.T) {
	t.Parallel()

	t.Run("public NXDOMAIN falls back to local resolver", func(t *testing.T) {
		t.Parallel()
		rootIP := netip.MustParseAddr("198.41.0.4")
		r := &dnslookup.Resolver{
			Roots: []netip.Addr{rootIP},
			Exchange: func(_ context.Context, _ netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
				return dnsmessage.Message{
					Header:    dnsmessage.Header{ID: q.Header.ID, Response: true, Authoritative: true, RCode: dnsmessage.RCodeNameError},
					Questions: q.Questions,
				}, nil
			},
			LocalLookup: func(_ context.Context, host string) ([]netip.Addr, error) {
				if host != "console.c1.internal" {
					t.Errorf("local lookup got %q, want console.c1.internal", host)
				}
				return []netip.Addr{netip.MustParseAddr("100.64.0.5")}, nil
			},
		}

		got, err := r.Lookup(t.Context(), "console.c1.internal", dnslookup.Options{})
		if err != nil {
			t.Fatalf("Lookup: %v", err)
		}
		if want := []netip.Addr{netip.MustParseAddr("100.64.0.5")}; !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})

	t.Run("public NODATA with local not-found returns ErrNotFound", func(t *testing.T) {
		t.Parallel()
		rootIP := netip.MustParseAddr("198.41.0.4")
		authIP := netip.MustParseAddr("198.51.100.1")
		var localCalled atomic.Bool
		r := &dnslookup.Resolver{
			Roots: []netip.Addr{rootIP},
			Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
				resp := dnsmessage.Message{Header: dnsmessage.Header{ID: q.Header.ID, Response: true}, Questions: q.Questions}
				if server == rootIP {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.example.com.", authIP.String())}
					return resp, nil
				}
				resp.Header.Authoritative = true
				return resp, nil // NODATA (NOERROR, empty Answers)
			},
			LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
				localCalled.Store(true)
				return nil, &net.DNSError{Err: "no such host", Name: "console.c1.example.com", IsNotFound: true}
			},
		}

		_, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{})
		if !errors.Is(err, dnslookup.ErrNotFound) {
			t.Fatalf("got %v, want ErrNotFound", err)
		}
		if !localCalled.Load() {
			t.Error("expected local resolver fallback to be tried after NODATA")
		}
	})

	t.Run("private-only cluster prefers local split-horizon IP over public IP", func(t *testing.T) {
		t.Parallel()
		rootIP := netip.MustParseAddr("198.41.0.4")
		authIP := netip.MustParseAddr("198.51.100.1")
		r := &dnslookup.Resolver{
			Roots: []netip.Addr{rootIP},
			Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
				resp := dnsmessage.Message{Header: dnsmessage.Header{ID: q.Header.ID, Response: true}, Questions: q.Questions}
				if server == rootIP {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.example.com.", authIP.String())}
					return resp, nil
				}
				resp.Header.Authoritative = true
				if q.Questions[0].Type == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{aRecord(t, "console.c1.example.com.", "203.0.113.1")}
				}
				return resp, nil
			},
			LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
				return []netip.Addr{netip.MustParseAddr("10.0.1.5")}, nil
			},
		}

		got, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{PrivateOnly: true})
		if err != nil {
			t.Fatalf("Lookup: %v", err)
		}
		if want := []netip.Addr{netip.MustParseAddr("10.0.1.5")}; !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})

	t.Run("private-only cluster still bypasses local negative cache via public DNS", func(t *testing.T) {
		t.Parallel()
		rootIP := netip.MustParseAddr("198.41.0.4")
		authIP := netip.MustParseAddr("198.51.100.1")
		r := &dnslookup.Resolver{
			Roots: []netip.Addr{rootIP},
			Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
				resp := dnsmessage.Message{Header: dnsmessage.Header{ID: q.Header.ID, Response: true}, Questions: q.Questions}
				if server == rootIP {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.example.com.", authIP.String())}
					return resp, nil
				}
				resp.Header.Authoritative = true
				if q.Questions[0].Type == dnsmessage.TypeA {
					resp.Answers = []dnsmessage.Resource{aRecord(t, "console.c1.example.com.", "10.0.1.5")}
				}
				return resp, nil
			},
			LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
				return nil, &net.DNSError{Err: "no such host", Name: "console.c1.example.com", IsNotFound: true}
			},
		}

		got, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{PrivateOnly: true})
		if err != nil {
			t.Fatalf("Lookup: %v", err)
		}
		if want := []netip.Addr{netip.MustParseAddr("10.0.1.5")}; !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})

	t.Run("air-gapped network falls back to local resolver after port 53 and DoH fail", func(t *testing.T) {
		t.Parallel()
		doh := startFakeDoH(t, func(q dnsmessage.Message) (dnsmessage.Message, int) {
			return dnsmessage.Message{}, http.StatusBadGateway
		})
		r := &dnslookup.Resolver{
			Roots: []netip.Addr{netip.MustParseAddr("198.41.0.4")},
			Exchange: func(context.Context, netip.Addr, dnsmessage.Message) (dnsmessage.Message, error) {
				return dnsmessage.Message{}, errors.New("network is unreachable")
			},
			DoHEndpoints: []string{doh.URL},
			DoHClient:    doh.Client(),
			LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
				return []netip.Addr{netip.MustParseAddr("10.0.0.9")}, nil
			},
		}

		got, err := r.Lookup(t.Context(), "console.c1.local", dnslookup.Options{})
		if err != nil {
			t.Fatalf("Lookup: %v", err)
		}
		if want := []netip.Addr{netip.MustParseAddr("10.0.0.9")}; !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})
}

func TestLookupRespectsContextCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(t.Context())
	sentinel := errors.New("interrupted")
	cancel(sentinel)

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{netip.MustParseAddr("198.41.0.4")},
		Exchange: func(ctx context.Context, _ netip.Addr, _ dnsmessage.Message) (dnsmessage.Message, error) {
			return dnsmessage.Message{}, context.Cause(ctx)
		},
		LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
			t.Fatal("local lookup should not run on canceled context")
			return nil, nil
		},
	}

	_, err := r.Lookup(ctx, "console.example.com", dnslookup.Options{})
	if !errors.Is(err, sentinel) {
		t.Fatalf("got %v, want %v", err, sentinel)
	}
}

func TestRootProbingIsBoundedWhenPort53IsBlocked(t *testing.T) {
	t.Parallel()
	var attempts atomic.Int32
	doh := startFakeDoH(t, func(q dnsmessage.Message) (dnsmessage.Message, int) {
		resp := dnsmessage.Message{Header: dnsmessage.Header{ID: 0, Response: true}, Questions: q.Questions}
		if q.Questions[0].Type == dnsmessage.TypeA {
			resp.Answers = []dnsmessage.Resource{aRecord(t, "console.example.com.", "192.0.2.99")}
		}
		return resp, http.StatusOK
	})
	r := &dnslookup.Resolver{
		Exchange: func(context.Context, netip.Addr, dnsmessage.Message) (dnsmessage.Message, error) {
			attempts.Add(1)
			return dnsmessage.Message{}, errors.New("i/o timeout")
		},
		DoHEndpoints: []string{doh.URL},
		DoHClient:    doh.Client(),
	}

	got, err := r.Lookup(t.Context(), "console.example.com", dnslookup.Options{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if want := []netip.Addr{netip.MustParseAddr("192.0.2.99")}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if n := attempts.Load(); n > 4 {
		t.Errorf("tried %d root servers when port 53 is blocked, want bounded <= 4", n)
	}
}

func TestPartialSubzoneDelegationDisagreementFailsFast(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	ns1IP := netip.MustParseAddr("198.51.100.1")
	ns2IP := netip.MustParseAddr("198.51.100.2")

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			resp := dnsmessage.Message{Header: dnsmessage.Header{ID: q.Header.ID, Response: true}, Questions: q.Questions}
			switch server {
			case rootIP:
				// Put ns2 first so queryAny probes ns2 (NXDOMAIN) and reaches queryAllAuthoritative.
				resp.Authorities = []dnsmessage.Resource{
					nsRecord(t, "example.com.", "ns2.example.com."),
					nsRecord(t, "example.com.", "ns1.example.com."),
				}
				resp.Additionals = []dnsmessage.Resource{
					aRecord(t, "ns2.example.com.", ns2IP.String()),
					aRecord(t, "ns1.example.com.", ns1IP.String()),
				}
				return resp, nil
			case ns1IP:
				// ns1 already delegates c1.example.com (AA=0 referral).
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "c1.example.com.", "ns1.sub.net.")}
				return resp, nil
			case ns2IP:
				// ns2 has not received the delegation yet.
				resp.Header.Authoritative = true
				resp.Header.RCode = dnsmessage.RCodeNameError
				return resp, nil
			default:
				return dnsmessage.Message{}, fmt.Errorf("unexpected server %s", server)
			}
		},
		LocalLookup: func(context.Context, string) ([]netip.Addr, error) {
			t.Fatal("must not fall back to local lookup on partial delegation disagreement")
			return nil, nil
		},
	}

	_, err := r.Lookup(t.Context(), "console.c1.example.com", dnslookup.Options{})
	var disagree *dnslookup.DisagreementError
	if !errors.As(err, &disagree) {
		t.Fatalf("got %v, want *DisagreementError", err)
	}
	for _, want := range []string{"ns1.example.com: delegates c1.example.com", "ns2.example.com: not found"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err.Error(), want)
		}
	}
}

func TestOutOfBailiwickNSTransportErrorFallsBackToDoH(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	comIP := netip.MustParseAddr("192.5.6.30")
	netIP := netip.MustParseAddr("192.5.6.31")

	doh := startFakeDoH(t, func(q dnsmessage.Message) (dnsmessage.Message, int) {
		resp := dnsmessage.Message{Header: dnsmessage.Header{ID: 0, Response: true}, Questions: q.Questions}
		if q.Questions[0].Type == dnsmessage.TypeA {
			resp.Answers = []dnsmessage.Resource{aRecord(t, "console.example.com.", "192.0.2.66")}
		}
		return resp, http.StatusOK
	})

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			name := strings.ToLower(q.Questions[0].Name.String())
			resp := dnsmessage.Message{Header: dnsmessage.Header{ID: q.Header.ID, Response: true}, Questions: q.Questions}
			switch server {
			case rootIP:
				if strings.HasSuffix(name, ".net.") {
					resp.Authorities = []dnsmessage.Resource{nsRecord(t, "net.", "a.gtld-servers.net.")}
					resp.Additionals = []dnsmessage.Resource{aRecord(t, "a.gtld-servers.net.", netIP.String())}
					return resp, nil
				}
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "com.", "a.gtld-servers.net.")}
				resp.Additionals = []dnsmessage.Resource{aRecord(t, "a.gtld-servers.net.", comIP.String())}
				return resp, nil
			case comIP:
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.provider.net.")}
				return resp, nil
			case netIP:
				return dnsmessage.Message{}, errors.New("i/o timeout")
			default:
				return dnsmessage.Message{}, fmt.Errorf("unexpected server %s", server)
			}
		},
		DoHEndpoints: []string{doh.URL},
		DoHClient:    doh.Client(),
	}

	got, err := r.Lookup(t.Context(), "console.example.com", dnslookup.Options{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if want := []netip.Addr{netip.MustParseAddr("192.0.2.66")}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestAAAAErrorDoesNotDiscardValidAAnswer(t *testing.T) {
	t.Parallel()

	rootIP := netip.MustParseAddr("198.41.0.4")
	authIP := netip.MustParseAddr("198.51.100.1")

	r := &dnslookup.Resolver{
		Roots: []netip.Addr{rootIP},
		Exchange: func(_ context.Context, server netip.Addr, q dnsmessage.Message) (dnsmessage.Message, error) {
			resp := dnsmessage.Message{Header: dnsmessage.Header{ID: q.Header.ID, Response: true}, Questions: q.Questions}
			if server == rootIP {
				resp.Authorities = []dnsmessage.Resource{nsRecord(t, "example.com.", "ns1.example.com.")}
				resp.Additionals = []dnsmessage.Resource{aRecord(t, "ns1.example.com.", authIP.String())}
				return resp, nil
			}
			resp.Header.Authoritative = true
			if q.Questions[0].Type == dnsmessage.TypeA {
				resp.Answers = []dnsmessage.Resource{aRecord(t, "console.example.com.", "192.0.2.44")}
				return resp, nil
			}
			resp.Header.RCode = dnsmessage.RCodeNotImplemented
			return resp, nil
		},
	}

	got, err := r.Lookup(t.Context(), "console.example.com", dnslookup.Options{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if want := []netip.Addr{netip.MustParseAddr("192.0.2.44")}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
