package relay

import (
	"slices"
	"testing"

	"github.com/elythia-network/mkq-relay/internal/config"
	"github.com/elythia-network/mkq-relay/internal/safehttp"
)

func routeNames(o *outbound) []string {
	if o.routes == nil {
		return nil
	}
	var names []string
	for _, st := range o.routes.Status(o.relay) {
		names = append(names, st.Name)
	}
	return names
}

func TestNewOutboundDirect(t *testing.T) {
	o, err := newOutbound(&config.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if o.routes != nil || o.relay != nil {
		t.Errorf("no proxies configured, but routes were built: %v", routeNames(o))
	}
	if o.fetch == nil || o.deliver == nil {
		t.Fatal("round trippers missing")
	}
}

func TestNewOutboundProxiesAndWorkersRelay(t *testing.T) {
	cfg := &config.Config{Outbound: config.Outbound{
		Proxies: []string{"http://p1.example:3128", config.RelayRouteName, "http://p2.example:3128"},
		WorkersRelay: config.WorkersRelay{
			Endpoint:   "https://relay.example.workers.dev",
			Secrets:    []string{"s"},
			Purposes:   []string{"deliver"},
			DailyLimit: 10,
		},
	}}
	o, err := newOutbound(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if o.relay == nil || !o.routes.HasRelay() {
		t.Fatal("Workers relay route was not built")
	}
	// 経路は設定の順に並ぶ (先頭のプロキシ、Workers、次のプロキシ)。
	want := []string{"proxy:p1.example:3128", safehttp.RelayRouteName, "proxy:p2.example:3128"}
	if got := routeNames(o); !slices.Equal(got, want) {
		t.Errorf("routes = %v, want %v", got, want)
	}
}

func TestAllowedNetworks(t *testing.T) {
	cfg := &config.Config{Outbound: config.Outbound{AllowedPrivateNetworks: []string{"10.0.0.0/8"}}}
	if got := allowedNetworks(cfg); !slices.Equal(got, []string{"10.0.0.0/8"}) {
		t.Errorf("allowed = %v", got)
	}
	cfg.AllowPrivateAddress = true
	if got := allowedNetworks(cfg); !slices.Contains(got, "0.0.0.0/0") || !slices.Contains(got, "::/0") {
		t.Errorf("test mode must allow every address, got %v", got)
	}
}
