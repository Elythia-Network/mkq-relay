package config

// 外向き通信 (フォワードプロキシ、送信元アドレス、Workers 中継) の設定。
// 検証の規則は elythia の internal/config/config.go (validateProxyURL /
// validateProxyList / OutboundProxies / OutboundRoutes / UsesWorkersRelay) と
// internal/config/workers_relay.go から移植し、YAML ではなく環境変数から読む
// 形にした。出自は internal/ELYTHIA_PROVENANCE.md を参照。

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// RelayRouteName is the entry of RELAY_PROXIES that places the Workers relay
// among the outbound routes. It equals safehttp.RelayRouteName.
const RelayRouteName = "workers"

// DefaultWorkersRelayDailyLimit stays below the 100,000 requests a day of the
// Workers Free plan, with a margin for requests the relay does not count.
const DefaultWorkersRelayDailyLimit = 90000

// maxWorkersRelaySecrets: the current secret and the next, while rotating.
const maxWorkersRelaySecrets = 2

// workersRelayPurposes are the purposes the Workers relay may carry.
//
// media / other は受けない。中継 Worker は宛先へ送るヘッダーを絞り、応答の
// 読み出しも時間で打ち切るので、大きな本文や認証ヘッダー付きの要求は壊れる。
var workersRelayPurposes = []string{"deliver", "fetch"}

var httpProxySchemes = []string{"http", "https", "socks5", "socks5h"}

// Outbound is the outbound HTTP configuration.
type Outbound struct {
	// Proxies are the outbound routes in the order they are tried: forward
	// proxy URLs, and RelayRouteName at the position of the Workers relay.
	Proxies []string
	// ProxyBypassHosts are sent directly (still SSRF-checked).
	ProxyBypassHosts []string
	// OutgoingAddress is the local IP address to send from ("" = kernel pick).
	OutgoingAddress string
	// OutgoingAddressFamily is "ipv4", "ipv6" or "" (both).
	OutgoingAddressFamily string
	// AllowedPrivateNetworks are CIDRs exempt from the private-address check.
	AllowedPrivateNetworks []string
	// WorkersRelay is set when Proxies names RelayRouteName.
	WorkersRelay WorkersRelay
}

// WorkersRelay is the resolved Workers relay route.
type WorkersRelay struct {
	Endpoint   string
	Secrets    []string
	Purposes   []string
	DailyLimit int64
	ViaProxy   bool
}

// ForwardProxies returns the forward proxy URLs, without the Workers relay.
func (o Outbound) ForwardProxies() []string {
	var out []string
	for _, p := range o.Proxies {
		if p != RelayRouteName {
			out = append(out, p)
		}
	}
	return out
}

// UsesWorkersRelay reports whether the Workers relay is one of the routes.
func (o Outbound) UsesWorkersRelay() bool {
	return slices.Contains(o.Proxies, RelayRouteName)
}

// splitList splits a comma-separated value. An unset value is nil; an empty
// element is kept so the caller can reject it.
func splitList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

func loadOutbound(get func(key, def string) string) (Outbound, []error) {
	var errs []error
	o := Outbound{
		Proxies:                splitList(get("RELAY_PROXIES", "")),
		ProxyBypassHosts:       splitList(get("RELAY_PROXY_BYPASS_HOSTS", "")),
		OutgoingAddress:        get("RELAY_OUTGOING_ADDRESS", ""),
		OutgoingAddressFamily:  strings.ToLower(get("RELAY_OUTGOING_ADDRESS_FAMILY", "")),
		AllowedPrivateNetworks: splitList(get("RELAY_ALLOWED_PRIVATE_NETWORKS", "")),
	}

	if err := validateProxyList(o.Proxies); err != nil {
		errs = append(errs, err)
	}
	for i, h := range o.ProxyBypassHosts {
		if h == "" {
			errs = append(errs, fmt.Errorf("RELAY_PROXY_BYPASS_HOSTS[%d]: empty entry", i))
		}
	}
	// safehttp は解釈できない値を黙って無視する (既定の動きに倒れる)。送信元を
	// 固定したつもりで別のアドレスから出ないよう、起動時に止める。
	if o.OutgoingAddress != "" && net.ParseIP(o.OutgoingAddress) == nil {
		errs = append(errs, fmt.Errorf("RELAY_OUTGOING_ADDRESS: not an IP address: %q", o.OutgoingAddress))
	}
	switch o.OutgoingAddressFamily {
	case "", "ipv4", "ipv6":
	default:
		errs = append(errs, fmt.Errorf("RELAY_OUTGOING_ADDRESS_FAMILY: must be ipv4 or ipv6, got %q", o.OutgoingAddressFamily))
	}
	for i, c := range o.AllowedPrivateNetworks {
		if _, _, err := net.ParseCIDR(c); err != nil {
			errs = append(errs, fmt.Errorf("RELAY_ALLOWED_PRIVATE_NETWORKS[%d]: not a CIDR: %q", i, c))
		}
	}

	wr, err := resolveWorkersRelay(get, o.Proxies)
	if err != nil {
		errs = append(errs, err)
	}
	o.WorkersRelay = wr
	return o, errs
}

// validateProxyURL rejects a proxy setting the transport cannot use.
//
// **起動時に止める。** 解釈できない値を黙って直結に倒すと、プロキシで送信元を
// 隠すつもりのまま素の IP で外へ出る。エラーには値そのものを出さない
// (socks5://user:pass@host の形で認証情報を含みうる)。
func validateProxyURL(key, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("%s: not a URL with a host (expected e.g. http://proxy.example:3128)", key)
	}
	if !slices.Contains(httpProxySchemes, strings.ToLower(u.Scheme)) {
		return fmt.Errorf("%s: unsupported scheme %q (supported: %s)", key, u.Scheme, strings.Join(httpProxySchemes, ", "))
	}
	return nil
}

// validateProxyList checks every entry of RELAY_PROXIES.
//
// **空の要素はエラーにする。** 末尾のカンマなどで、書いたつもりのプロキシが
// 減ったことに気付けなくなるため。
func validateProxyList(proxies []string) error {
	for i, p := range proxies {
		key := fmt.Sprintf("RELAY_PROXIES[%d]", i)
		if p == "" {
			return fmt.Errorf("%s: empty entry", key)
		}
		if p == RelayRouteName {
			continue
		}
		if err := validateProxyURL(key, p); err != nil {
			return err
		}
	}
	return nil
}

// resolveWorkersRelay validates the RELAY_WORKERS_RELAY_* settings. They are
// read only when RELAY_PROXIES names the relay; otherwise a set endpoint is
// reported with a warning.
//
// エラーにはシークレットも endpoint の値も出さない。
func resolveWorkersRelay(get func(key, def string) string, proxies []string) (WorkersRelay, error) {
	endpoint := get("RELAY_WORKERS_RELAY_ENDPOINT", "")
	n := 0
	for _, p := range proxies {
		if p == RelayRouteName {
			n++
		}
	}
	if n == 0 {
		if endpoint != "" {
			slog.Warn("config: RELAY_WORKERS_RELAY_ENDPOINT is set but RELAY_PROXIES does not list " + RelayRouteName + "; the Workers relay is not used")
		}
		return WorkersRelay{}, nil
	}
	if n > 1 {
		return WorkersRelay{}, fmt.Errorf("RELAY_PROXIES: %q is listed %d times (list it once)", RelayRouteName, n)
	}
	if n == len(proxies) {
		// 中継を使えない要求 (http の宛先、purposes に無い用途) の行き先が無くなる。
		// 直接はつながないので、プロキシを 1 つ以上要る。
		return WorkersRelay{}, errors.New("RELAY_PROXIES: list at least one forward proxy with " + RelayRouteName)
	}

	u, err := url.Parse(endpoint)
	// パスは書かせない。Worker は /relay と /health だけに答える。
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return WorkersRelay{}, errors.New("RELAY_WORKERS_RELAY_ENDPOINT: expected an https URL without credentials, path or query, such as https://relay.example.workers.dev")
	}
	secrets := splitList(get("RELAY_WORKERS_RELAY_SECRETS", ""))
	if len(secrets) == 0 || len(secrets) > maxWorkersRelaySecrets {
		return WorkersRelay{}, fmt.Errorf("RELAY_WORKERS_RELAY_SECRETS: write one or %d secrets", maxWorkersRelaySecrets)
	}
	for i, sec := range secrets {
		if sec == "" {
			return WorkersRelay{}, fmt.Errorf("RELAY_WORKERS_RELAY_SECRETS[%d]: empty", i)
		}
	}
	purposes := splitList(get("RELAY_WORKERS_RELAY_PURPOSES", ""))
	if len(purposes) == 0 {
		purposes = []string{"deliver"}
	}
	for i, p := range purposes {
		if !slices.Contains(workersRelayPurposes, p) {
			return WorkersRelay{}, fmt.Errorf("RELAY_WORKERS_RELAY_PURPOSES[%d]: %q (supported: deliver, fetch)", i, p)
		}
	}
	limit := int64(DefaultWorkersRelayDailyLimit)
	if raw := get("RELAY_WORKERS_RELAY_DAILY_LIMIT", ""); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v <= 0 {
			return WorkersRelay{}, errors.New("RELAY_WORKERS_RELAY_DAILY_LIMIT: must be a positive integer")
		}
		limit = v
	}
	viaProxy := false
	if raw := get("RELAY_WORKERS_RELAY_VIA_PROXY", ""); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return WorkersRelay{}, errors.New("RELAY_WORKERS_RELAY_VIA_PROXY: must be a boolean")
		}
		viaProxy = v
	}
	return WorkersRelay{
		Endpoint:   endpoint,
		Secrets:    secrets,
		Purposes:   purposes,
		DailyLimit: limit,
		ViaProxy:   viaProxy,
	}, nil
}
