package e2e

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/elythia-network/mkq-relay/internal/config"
)

// forwardProxy is a minimal HTTP forward proxy for plain-http destinations.
// It records "METHOD host/path" for every request it forwards.
type forwardProxy struct {
	srv  *httptest.Server
	mu   sync.Mutex
	seen []string
}

func newForwardProxy(t *testing.T) *forwardProxy {
	t.Helper()
	p := &forwardProxy{}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !req.URL.IsAbs() {
			http.Error(w, "not a proxy request", http.StatusBadRequest)
			return
		}
		p.mu.Lock()
		p.seen = append(p.seen, req.Method+" "+req.URL.Host+req.URL.Path)
		p.mu.Unlock()
		out := req.Clone(req.Context())
		out.RequestURI = ""
		out.Header.Del("Proxy-Connection")
		resp, err := http.DefaultTransport.RoundTrip(out)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		buf := make([]byte, 32<<10)
		for {
			n, rerr := resp.Body.Read(buf)
			if n > 0 {
				_, _ = w.Write(buf[:n])
			}
			if rerr != nil {
				return
			}
		}
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *forwardProxy) saw(prefix string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.seen {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

// deadProxyURL returns a proxy URL on a port nothing listens on.
func deadProxyURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return "http://" + addr
}

func runRelayFlowThroughProxy(t *testing.T, h *harness, p *forwardProxy) {
	t.Helper()
	a := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	b := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	subscribe(t, h, a)
	subscribe(t, h, b)
	id, _, body := create(a, "relay", true)
	a.post(h, "relay", body)
	b.waitFor("relayed Create via proxy", withID(id))

	// 鍵の取得 (GET) と配送 (POST) の両方がプロキシを通っている。
	if !p.saw("GET " + a.domain() + "/users/relay") {
		t.Errorf("key fetch did not go through the proxy: %v", p.seen)
	}
	if !p.saw("POST " + b.domain() + "/inbox") {
		t.Errorf("delivery did not go through the proxy: %v", p.seen)
	}
}

func TestForwardProxy(t *testing.T) {
	p := newForwardProxy(t)
	h := newHarness(t, func(c *config.Config) {
		c.Outbound.Proxies = []string{p.srv.URL}
	})
	runRelayFlowThroughProxy(t, h, p)

	// 用途ごとの要求数と経路の状態がメトリクスに出る。
	if got := gatherValue(t, h, "relay_outbound_requests_total", map[string]string{"purpose": "deliver", "result": "response"}); got < 2 {
		t.Errorf("deliver responses = %v, want >= 2", got)
	}
	if got := gatherValue(t, h, "relay_outbound_requests_total", map[string]string{"purpose": "fetch", "result": "response"}); got < 1 {
		t.Errorf("fetch responses = %v, want >= 1", got)
	}
	route := "proxy:" + strings.TrimPrefix(p.srv.URL, "http://")
	if got := gatherValue(t, h, "relay_outbound_route_up", map[string]string{"route": route}); got != 1 {
		t.Errorf("route_up{%s} = %v, want 1", route, got)
	}
}

func TestForwardProxyFailover(t *testing.T) {
	p := newForwardProxy(t)
	dead := deadProxyURL(t)
	h := newHarness(t, func(c *config.Config) {
		c.Outbound.Proxies = []string{dead, p.srv.URL}
	})
	runRelayFlowThroughProxy(t, h, p)

	// 落ちているプロキシは避ける経路として記録される。
	route := "proxy:" + strings.TrimPrefix(dead, "http://")
	if got := gatherValue(t, h, "relay_outbound_route_up", map[string]string{"route": route}); got != 0 {
		t.Errorf("route_up{%s} = %v, want 0", route, got)
	}
}

// gatherValue returns the value of the metric family name whose labels
// include want, or -1 if absent.
func gatherValue(t *testing.T, h *harness, name string, want map[string]string) float64 {
	t.Helper()
	families, err := h.reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
	metrics:
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			for k, v := range want {
				if labels[k] != v {
					continue metrics
				}
			}
			if c := m.GetCounter(); c != nil {
				return c.GetValue()
			}
			return m.GetGauge().GetValue()
		}
	}
	return -1
}
