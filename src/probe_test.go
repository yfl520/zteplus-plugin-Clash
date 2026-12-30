package main

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	O "github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
)

func trustProbeServer(t *testing.T, s *httptest.Server) {
	t.Helper()
	if err := ca.AddCertificate(string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}))); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ca.ResetCertificate)
}

func countingProbe(t *testing.T, requests *atomic.Int32) func(context.Context, node) (map[string]int64, error) {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	trustProbeServer(t, server)
	peer := reviewPeer()
	peer.dial = func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
		if err != nil {
			return nil, err
		}
		return O.NewConn(c, peer), nil
	}
	return func(ctx context.Context, _ node) (map[string]int64, error) {
		return probeAdapterTarget(ctx, peer, new(atomic.Int32), "example.com", "/generate_204")
	}
}

func TestUnifiedDelayOnOneTLSConnection(t *testing.T) {
	type connectionRequests struct{}
	var lone, reused atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		num := r.Context().Value(connectionRequests{}).(*int)
		*num++
		if r.Host != "example.com" || r.URL.Path != "/generate_204" {
			t.Errorf("unexpected test request: %s%s", r.Host, r.URL.Path)
		}
		switch {
		case *num == 1 && r.Close:
			lone.Add(1)
		case *num == 2 && r.Close:
			reused.Add(1)
		case *num != 1:
			t.Errorf("unexpected request %d on the same connection", *num)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.Config.ConnContext = func(ctx context.Context, _ net.Conn) context.Context {
		return context.WithValue(ctx, connectionRequests{}, new(int))
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	trustProbeServer(t, server)
	var dials atomic.Int32
	peer := reviewPeer()
	peer.dial = func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		dials.Add(1)
		c, err := (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
		if err != nil {
			return nil, err
		}
		return O.NewConn(c, peer), nil
	}

	for _, mode := range []struct {
		name    string
		unified bool
	}{{"default", false}, {"unified", true}} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			ctx := (plan{UnifiedDelay: mode.unified}).probeContext(context.Background(), "")
			res, err := probeAdapterTarget(ctx, peer, new(atomic.Int32), "example.com", "/generate_204")
			if err != nil {
				t.Fatal(err)
			}
			warm, ok := res["UnifiedMillis"]
			if ok != mode.unified || res["UnifiedFallback"] != 0 || res["FirstMillis"] < res["ConnectMillis"] {
				t.Fatalf("unexpected timings: %v", res)
			}
			selected := res["FirstMillis"]
			if mode.unified {
				selected = warm
			}
			if res["Millis"] != selected {
				t.Fatalf("incorrect ranking latency: %v", res)
			}
		})
	}
	t.Cleanup(func() {
		if dials.Load() != 2 || lone.Load() != 1 || reused.Load() != 1 {
			t.Errorf("want one cold probe and one reused connection, got %d dials, %d cold and %d reused", dials.Load(), lone.Load(), reused.Load())
		}
	})
}

func TestUnifiedDelayResponsesAndBudget(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	certs := server.TLS.Certificates
	trustProbeServer(t, server)
	server.Close()
	const ok204 = "HTTP/1.1 204 No Content\r\n\r\n"
	const non204 = "HTTP/1.1 302 Found\r\nLocation: https://example.com/other\r\nContent-Length: 999999999\r\n\r\n"
	oversized := "HTTP/1.1 204 No Content\r\nX-Large: " + strings.Repeat("x", 40<<10) + "\r\n\r\n"
	for _, test := range []struct {
		name, first, second string
		requests            int
		fallback            bool
		firstError          bool
		cancel              bool
		deadline            time.Duration
		stall               bool
		wantErr             error
	}{
		{name: "warm", first: ok204, second: ok204, requests: 2},
		{name: "first rejected", first: non204, requests: 1, firstError: true},
		{name: "first incomplete", first: "HTTP/1.1 204 No Content\r\n", requests: 1, firstError: true},
		{name: "first header too large", first: oversized, requests: 1, firstError: true},
		{name: "first closes", first: "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n", requests: 1, fallback: true},
		{name: "second rejected", first: ok204, second: non204, requests: 2, fallback: true},
		{name: "second EOF", first: ok204, requests: 2, fallback: true},
		{name: "second header too large", first: ok204, second: oversized, requests: 2, fallback: true},
		{name: "caller canceled", first: ok204, requests: 2, cancel: true, wantErr: context.Canceled},
		{name: "caller deadline", first: ok204, requests: 2, deadline: 8500 * time.Millisecond, stall: true, wantErr: context.DeadlineExceeded},
		{name: "shared budget", first: ok204, requests: 2, stall: true, fallback: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := (plan{UnifiedDelay: true}).probeContext(context.Background(), "")
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				if test.deadline != 0 {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, test.deadline)
					defer stop()
				}
				client, rawServer := net.Pipe()
				defer client.Close()
				count := make(chan int, 1)
				go func() {
					n := 0
					defer func() { count <- n }()
					defer rawServer.Close()
					link := tls.Server(rawServer, &tls.Config{Certificates: certs, SessionTicketsDisabled: true})
					reader := bufio.NewReader(link)
					for _, response := range []string{test.first, test.second} {
						if _, err := http.ReadRequest(reader); err != nil {
							return
						}
						n++
						if n == 2 {
							if test.cancel {
								cancel()
								return
							}
							if test.stall {
								_, _ = reader.ReadByte()
								return
							}
						}
						if response == "" {
							return
						}
						if n == 1 {
							time.Sleep(7 * time.Second)
						} else {
							time.Sleep(time.Second)
						}
						if _, err := io.WriteString(link, response); err != nil {
							return
						}
						if n == 1 && test.firstError {
							return
						}
					}
				}()
				peer := reviewPeer()
				peer.dial = func(context.Context, *C.Metadata) (C.Conn, error) {
					time.Sleep(time.Second)
					return O.NewConn(client, peer), nil
				}
				started := time.Now()
				res, err := probeAdapterTarget(ctx, peer, new(atomic.Int32), "example.com", "/generate_204")
				elapsed := time.Since(started)
				if calls := <-count; calls != test.requests {
					t.Fatalf("got %d requests on first connection, want %d", calls, test.requests)
				}
				if test.wantErr != nil {
					if !errors.Is(err, test.wantErr) || res != nil {
						t.Fatalf("want cancellation error %v, got %v and %v", test.wantErr, err, res)
					}
					return
				}
				if test.firstError {
					if err == nil || res != nil {
						t.Fatalf("first request failed, got %v and %v", err, res)
					}
					return
				}
				if err != nil || res["FirstMillis"] != 8000 || res["ConnectMillis"] != 1000 {
					t.Fatalf("unexpected cold measurements: %v, %v", res, err)
				}
				warm, warmOK := res["UnifiedMillis"]
				if test.fallback {
					if res["Millis"] != 8000 || res["UnifiedFallback"] != 1 || warmOK {
						t.Fatalf("incorrect fallback: %v", res)
					}
				} else if res["Millis"] != 1000 || warm != 1000 || res["UnifiedFallback"] != 0 {
					t.Fatalf("warm timing includes cold work: %v", res)
				}
				if test.stall && elapsed != 10*time.Second {
					t.Fatalf("probe finished at %v, want shared 10s budget", elapsed)
				}
			})
		})
	}
}

func TestTLSStages(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"www.gstatic.com", "sub.example.org"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	raw, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "www.gstatic.com" && r.URL.Path == "/generate_204" {
			w.WriteHeader(204)
			return
		}
		if r.Host == "sub.example.org" {
			io.WriteString(w, sample)
			return
		}
		w.WriteHeader(400)
	}))
	s.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{raw}, PrivateKey: key}}}
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	s.StartTLS()
	defer s.Close()
	defer ca.ResetCertificate()
	p := reviewPeer()
	var observed atomic.Int32
	ctx := context.Background()
	check := func(t *testing.T, err error, stage string) {
		t.Helper()
		if err == nil || !strings.HasPrefix(err.Error(), stage+" · ") || !strings.Contains(err.Error(), "证书链不受信任") || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "sub.example.org") {
			t.Fatal("TLS stage or error redaction", stage)
		}
	}
	p.dial = func(context.Context, *C.Metadata) (C.Conn, error) { return nil, x509.UnknownAuthorityError{} }
	_, err = probeAdapter(ctx, p, &observed)
	check(t, err, "连接节点")
	// Exercise adapters which stringify TLS errors, through real loopback
	// sockets. No DNS or external service is involved.
	for _, kind := range []string{"http", "socks5", "trojan", "vmess", "vless", "anytls"} {
		t.Run(kind, func(t *testing.T) {
			c, e := net.DialTimeout("tcp", s.Listener.Addr().String(), 2*time.Second)
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			cfg := node{"name": "test", "type": kind, "tls": true, "server": "sub.example.org", "port": 443, "uuid": "00000000-0000-4000-8000-000000000001", "password": "example", "cipher": "auto", "alterId": 0}
			adapter, e := makeProxy(cfg, simulated{conn: c})
			if e != nil {
				t.Fatal(e)
			}
			defer adapter.Close()
			_, e = probeAdapter(ctx, adapter, &observed)
			check(t, e, "连接节点")
		})
	}
	p.dial = func(ctx context.Context, m *C.Metadata) (C.Conn, error) {
		if m.DstPort != 443 || (m.Host != "www.gstatic.com" && m.Host != "sub.example.org") {
			return nil, net.ErrClosed
		}
		c, e := (&net.Dialer{}).DialContext(ctx, "tcp", s.Listener.Addr().String())
		if e != nil {
			return nil, e
		}
		return O.NewConn(c, p), nil
	}
	_, err = probeAdapter(ctx, p, &observed)
	check(t, err, "经节点访问 www.gstatic.com")
	const addr = "https://sub.example.org/secret"
	_, err = fetch(ctx, addr, serverDialer{via: p}, nil)
	check(t, err, "下载订阅")
	root := t.TempDir()
	file := filepath.Join(root, "host.crt")
	if err = os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: raw}), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SSL_CERT_FILE", file)
	if !loadRouterRoots(filepath.Join(root, ".zteplus", "plugins", "lanroute", "data")) {
		t.Fatal("host environment root not loaded")
	}
	result, err := probeAdapter(ctx, p, &observed)
	if connected, ok := result["ConnectMillis"]; err != nil || !ok || connected < 0 || connected > result["Millis"] {
		t.Fatal("probe timings", err)
	}
	if body, e := fetch(ctx, addr, serverDialer{via: p}, nil); e != nil || string(body) != sample {
		t.Fatal("trusted subscription failed")
	}
}

func TestAdapterTLSMessages(t *testing.T) {
	for cause, want := range map[string]string{
		"certificate signed by unknown authority":                                       "不受信任",
		"certificate is valid for secret, not other":                                    "不匹配",
		"cannot validate certificate for secret because it doesn't contain any IP SANs": "不匹配",
		"certificate has expired or is not yet valid":                                   "有效期",
		"unhandled critical extension":                                                  "校验失败",
	} {
		e := errors.New("node.secret:443: tls: failed to verify certificate: x509: " + cause)
		message := transportError(e, "fallback").Error()
		if !strings.Contains(message, want) || strings.Contains(message, "secret") {
			t.Fatal("adapter error classification", want)
		}
	}
	root := t.TempDir()
	if hostBundle(filepath.Join(root, "plugins", "rpkg-v1", "lanroute", "data")) != filepath.Join(root, "config", "ca-certificates.crt") || hostBundle(filepath.Join(root, ".zteplus", "plugins", "rpkg-v1", "lanroute", "data")) != hostCAFile {
		t.Fatal("unexpected inferred bundle")
	}
}

func TestNodeTLSNoticeRestart(t *testing.T) {
	a := fixture(t)
	defer a.shutdown()
	addList(t, a, "test", "proxies:\n - {name: skip, type: madeup, server: example.org, port: 443}\n - {name: normal, type: http, server: example.org, port: 443}\n - {name: verify, type: http, tls: true, server: example.org, port: 443, skip-cert-verify: true}\n")
	b := newApp(a.upstream, a.file)
	b.load()
	defer b.shutdown()
	for _, app := range []*app{a, b} {
		nodes := api(t, app, "/status", nil, 200)["Nodes"].([]any)
		if len(nodes) != 2 || nodes[0].(map[string]any)["VerifyRequired"] != nil || nodes[1].(map[string]any)["VerifyRequired"] != true || app.saved.Catalog.Items[1]["skip-cert-verify"] != nil {
			t.Fatal("verification notice lost or misattributed")
		}
	}
}
