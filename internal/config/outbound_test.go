package config

import (
	"slices"
	"strings"
	"testing"
)

func withDomain(m map[string]string) map[string]string {
	m["RELAY_DOMAIN"] = "relay.example"
	return m
}

func TestOutboundDefaults(t *testing.T) {
	cfg, err := load(envOf(withDomain(map[string]string{})), true)
	if err != nil {
		t.Fatal(err)
	}
	o := cfg.Outbound
	if o.Proxies != nil || o.UsesWorkersRelay() || o.OutgoingAddress != "" || o.AllowedPrivateNetworks != nil {
		t.Errorf("outbound must be empty by default: %+v", o)
	}
}

func TestOutboundParsesLists(t *testing.T) {
	cfg, err := load(envOf(withDomain(map[string]string{
		"RELAY_PROXIES":                  "http://p1.example:3128, socks5h://user:pass@p2.example:1080",
		"RELAY_PROXY_BYPASS_HOSTS":       "a.example,b.example",
		"RELAY_OUTGOING_ADDRESS":         "192.0.2.10",
		"RELAY_OUTGOING_ADDRESS_FAMILY":  "IPv4",
		"RELAY_ALLOWED_PRIVATE_NETWORKS": "10.0.0.0/8, fd00::/8",
	})), true)
	if err != nil {
		t.Fatal(err)
	}
	o := cfg.Outbound
	if !slices.Equal(o.ForwardProxies(), []string{"http://p1.example:3128", "socks5h://user:pass@p2.example:1080"}) {
		t.Errorf("proxies: %v", o.ForwardProxies())
	}
	if !slices.Equal(o.ProxyBypassHosts, []string{"a.example", "b.example"}) {
		t.Errorf("bypass: %v", o.ProxyBypassHosts)
	}
	if o.OutgoingAddressFamily != "ipv4" || o.OutgoingAddress != "192.0.2.10" {
		t.Errorf("outgoing: %q %q", o.OutgoingAddress, o.OutgoingAddressFamily)
	}
	if len(o.AllowedPrivateNetworks) != 2 {
		t.Errorf("cidrs: %v", o.AllowedPrivateNetworks)
	}
}

func TestOutboundWorkersRelay(t *testing.T) {
	cfg, err := load(envOf(withDomain(map[string]string{
		"RELAY_PROXIES":                   "http://p1.example:3128,workers",
		"RELAY_WORKERS_RELAY_ENDPOINT":    "https://relay.example.workers.dev",
		"RELAY_WORKERS_RELAY_SECRETS":     "s1,s2",
		"RELAY_WORKERS_RELAY_PURPOSES":    "deliver,fetch",
		"RELAY_WORKERS_RELAY_DAILY_LIMIT": "1000",
		"RELAY_WORKERS_RELAY_VIA_PROXY":   "true",
	})), true)
	if err != nil {
		t.Fatal(err)
	}
	o := cfg.Outbound
	if !o.UsesWorkersRelay() || !slices.Equal(o.ForwardProxies(), []string{"http://p1.example:3128"}) {
		t.Errorf("routes: %v", o.Proxies)
	}
	wr := o.WorkersRelay
	if wr.Endpoint != "https://relay.example.workers.dev" || len(wr.Secrets) != 2 || wr.DailyLimit != 1000 || !wr.ViaProxy || len(wr.Purposes) != 2 {
		t.Errorf("workers relay: %+v", wr)
	}

	def, err := load(envOf(withDomain(map[string]string{
		"RELAY_PROXIES":                "http://p1.example:3128,workers",
		"RELAY_WORKERS_RELAY_ENDPOINT": "https://relay.example.workers.dev/",
		"RELAY_WORKERS_RELAY_SECRETS":  "s1",
	})), true)
	if err != nil {
		t.Fatal(err)
	}
	if d := def.Outbound.WorkersRelay; d.DailyLimit != DefaultWorkersRelayDailyLimit || !slices.Equal(d.Purposes, []string{"deliver"}) || d.ViaProxy {
		t.Errorf("workers relay defaults: %+v", d)
	}
}

func TestOutboundRejectsInvalid(t *testing.T) {
	relay := func(extra map[string]string) map[string]string {
		m := map[string]string{
			"RELAY_PROXIES":                "http://p1.example:3128,workers",
			"RELAY_WORKERS_RELAY_ENDPOINT": "https://relay.example.workers.dev",
			"RELAY_WORKERS_RELAY_SECRETS":  "s1",
		}
		for k, v := range extra {
			m[k] = v
		}
		return m
	}
	cases := map[string]map[string]string{
		"proxy without scheme":   {"RELAY_PROXIES": "proxy.example:3128"},
		"unsupported scheme":     {"RELAY_PROXIES": "socks4://proxy.example:1080"},
		"empty proxy entry":      {"RELAY_PROXIES": "http://p1.example:3128,"},
		"empty bypass entry":     {"RELAY_PROXY_BYPASS_HOSTS": "a.example,,b.example"},
		"bad outgoing address":   {"RELAY_OUTGOING_ADDRESS": "eth0"},
		"bad family":             {"RELAY_OUTGOING_ADDRESS_FAMILY": "dual"},
		"bad cidr":               {"RELAY_ALLOWED_PRIVATE_NETWORKS": "10.0.0.0"},
		"workers only":           {"RELAY_PROXIES": "workers", "RELAY_WORKERS_RELAY_ENDPOINT": "https://r.example", "RELAY_WORKERS_RELAY_SECRETS": "s"},
		"workers twice":          relay(map[string]string{"RELAY_PROXIES": "http://p.example:1,workers,workers"}),
		"http endpoint":          relay(map[string]string{"RELAY_WORKERS_RELAY_ENDPOINT": "http://relay.example.workers.dev"}),
		"endpoint with path":     relay(map[string]string{"RELAY_WORKERS_RELAY_ENDPOINT": "https://relay.example.workers.dev/relay"}),
		"endpoint with userinfo": relay(map[string]string{"RELAY_WORKERS_RELAY_ENDPOINT": "https://u:p@relay.example.workers.dev"}),
		"missing endpoint":       relay(map[string]string{"RELAY_WORKERS_RELAY_ENDPOINT": ""}),
		"no secret":              relay(map[string]string{"RELAY_WORKERS_RELAY_SECRETS": ""}),
		"three secrets":          relay(map[string]string{"RELAY_WORKERS_RELAY_SECRETS": "a,b,c"}),
		"empty secret":           relay(map[string]string{"RELAY_WORKERS_RELAY_SECRETS": "a,"}),
		"media purpose":          relay(map[string]string{"RELAY_WORKERS_RELAY_PURPOSES": "deliver,media"}),
		"zero daily limit":       relay(map[string]string{"RELAY_WORKERS_RELAY_DAILY_LIMIT": "0"}),
		"bad via proxy":          relay(map[string]string{"RELAY_WORKERS_RELAY_VIA_PROXY": "sometimes"}),
	}
	for name, env := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := load(envOf(withDomain(env)), true); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

// TestOutboundErrorMessages pins which check reports each mistake, so an
// operator sees the actual cause rather than a later check's symptom.
func TestOutboundErrorMessages(t *testing.T) {
	cases := []struct {
		proxies, want string
	}{
		{"http://p1.example:3128,", "RELAY_PROXIES[1]: empty entry"},
		{"http://", "RELAY_PROXIES[0]: not a URL with a host"},
		{"http:///path-only", "RELAY_PROXIES[0]: not a URL with a host"},
		{"ftp://p.example:21", "RELAY_PROXIES[0]: unsupported scheme"},
	}
	for _, c := range cases {
		_, err := load(envOf(withDomain(map[string]string{"RELAY_PROXIES": c.proxies})), true)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("RELAY_PROXIES=%q: error %v, want it to contain %q", c.proxies, err, c.want)
		}
	}
}

func TestOutboundErrorsDoNotLeakCredentials(t *testing.T) {
	_, err := load(envOf(withDomain(map[string]string{
		"RELAY_PROXIES":                "socks4://user:hunter2@proxy.example:1080,workers",
		"RELAY_WORKERS_RELAY_ENDPOINT": "https://relay.example.workers.dev",
		"RELAY_WORKERS_RELAY_SECRETS":  "topsecret,b,c",
	})), true)
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, s := range []string{"hunter2", "topsecret"} {
		if strings.Contains(err.Error(), s) {
			t.Errorf("error leaks %q: %v", s, err)
		}
	}
}
