package relay

// 外向き HTTP の組み立て。elythia の internal/server/outbound_http.go
// (outboundOpts / outboundRoutes / newWorkersRelay / redisRelayCounter /
// withProxyFailover / countAs) を移植し、Server の sync.Once による遅延生成を
// 起動時の 1 回の組み立てに置き換えた。出自は internal/ELYTHIA_PROVENANCE.md。

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/elythia-network/mkq-relay/internal/config"
	"github.com/elythia-network/mkq-relay/internal/safehttp"
)

// outbound holds the shared transport and its routes.
type outbound struct {
	routes  *safehttp.Routes
	relay   *safehttp.WorkersRelay
	counter *safehttp.RequestCounter
	// fetch and deliver share one transport (one connection pool) and differ
	// only in the purpose tag, which the Workers relay and the counter read.
	fetch   http.RoundTripper
	deliver http.RoundTripper
}

// allowedNetworks returns the CIDRs exempt from the private-address check.
func allowedNetworks(cfg *config.Config) []string {
	if cfg.AllowPrivateAddress {
		return []string{"0.0.0.0/0", "::/0"}
	}
	return cfg.Outbound.AllowedPrivateNetworks
}

func newOutbound(cfg *config.Config, rdb redis.UniversalClient) (*outbound, error) {
	o := &outbound{counter: &safehttp.RequestCounter{}}
	oc := cfg.Outbound
	allowed := allowedNetworks(cfg)
	forward := oc.ForwardProxies()

	// 中継 Worker を使わない構成でも、プロキシがあれば経路の並びを作る。止まった
	// プロキシの記録を全部の Transport で共有し、経路の状態として出すため。
	if oc.UsesWorkersRelay() || len(forward) > 0 {
		routes, err := safehttp.NewRoutes(oc.Proxies)
		if err != nil {
			// 設定の検査を通った値では起きない。起きたら黙って直結に倒さず止める。
			return nil, fmt.Errorf("outbound routes: %w", err)
		}
		o.routes = routes
	}

	opts := func() []safehttp.Option {
		proxies := safehttp.WithProxies(forward, oc.ProxyBypassHosts)
		if o.routes != nil {
			proxies = safehttp.WithRoutes(o.routes, oc.ProxyBypassHosts)
		}
		return []safehttp.Option{
			proxies,
			safehttp.WithOutgoingAddress(oc.OutgoingAddress),
			safehttp.WithAddressFamily(oc.OutgoingAddressFamily),
		}
	}

	if o.routes != nil && o.routes.HasRelay() {
		wr := oc.WorkersRelay
		// Worker への接続は、既定ではプロキシを通さない。プロキシが止まったときの
		// 代わりの経路なので、同じプロキシに頼ると一緒に止まる。
		relayOpts := opts()
		if !wr.ViaProxy {
			relayOpts = append(relayOpts, safehttp.WithProxies(nil, nil))
		}
		var tr http.RoundTripper = safehttp.NewSSRFSafeTransport(allowed, relayOpts...)
		if wr.ViaProxy && len(forward) >= 2 {
			tr = safehttp.ProxyFailover(tr)
		}
		purposes := make([]safehttp.Purpose, len(wr.Purposes))
		for i, p := range wr.Purposes {
			purposes[i] = safehttp.Purpose(p)
		}
		relay, err := safehttp.NewWorkersRelay(safehttp.WorkersRelayConfig{
			Endpoint:               wr.Endpoint,
			Secrets:                wr.Secrets,
			Purposes:               purposes,
			DailyLimit:             wr.DailyLimit,
			Counter:                &redisRelayCounter{rdb: rdb},
			Transport:              tr,
			AllowedPrivateNetworks: allowed,
			BypassHosts:            oc.ProxyBypassHosts,
		})
		if err != nil {
			return nil, fmt.Errorf("workers relay: %w", err)
		}
		o.relay = relay
	}

	tr := safehttp.NewSSRFSafeTransport(allowed, opts()...)
	// 配送先は多数のホストに分散するので、idle 接続を多めに保つ。
	tr.MaxIdleConns = 4096
	tr.MaxIdleConnsPerHost = 64

	var rt http.RoundTripper = tr
	switch {
	case o.routes != nil && o.routes.HasRelay():
		rt = safehttp.RouteFailover(rt, o.routes, o.relay)
	case len(forward) >= 2:
		// 送り直す先があるときだけ重ねる。
		rt = safehttp.ProxyFailover(rt)
	}
	// 印を付ける層を外側に置く。数える層は内側で印を読む。
	counted := o.counter.Wrap(rt)
	o.fetch = safehttp.TagPurpose(counted, safehttp.PurposeFetch)
	o.deliver = safehttp.TagPurpose(counted, safehttp.PurposeDeliver)
	return o, nil
}

// redisRelayCountTTL is how long the count of one day is kept.
const redisRelayCountTTL = 72 * time.Hour

// redisRelayCounter counts Workers relay requests per UTC day in Redis so
// that every process shares the daily limit.
type redisRelayCounter struct {
	rdb redis.UniversalClient
}

// Incr implements safehttp.RelayDailyCounter.
func (c *redisRelayCounter) Incr(ctx context.Context, day string) (int64, error) {
	key := "relay:workersRelay:count:" + day
	var incr *redis.IntCmd
	_, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		incr = p.Incr(ctx, key)
		p.Expire(ctx, key, redisRelayCountTTL)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return incr.Val(), nil
}

// outboundCollector exposes outbound request counts and route health.
type outboundCollector struct {
	o        *outbound
	requests *prometheus.Desc
	up       *prometheus.Desc
	quota    *prometheus.Desc
}

func newOutboundCollector(o *outbound) *outboundCollector {
	return &outboundCollector{
		o: o,
		requests: prometheus.NewDesc("relay_outbound_requests_total",
			"Outbound HTTP requests by purpose and result (response = an HTTP response was received).",
			[]string{"purpose", "result"}, nil),
		up: prometheus.NewDesc("relay_outbound_route_up",
			"1 when the outbound route (forward proxy or Workers relay) is usable, 0 while it is avoided.",
			[]string{"route"}, nil),
		quota: prometheus.NewDesc("relay_outbound_route_quota_reached",
			"1 when the Workers relay reached its daily limit.",
			[]string{"route"}, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *outboundCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.requests
	ch <- c.up
	ch <- c.quota
}

// Collect implements prometheus.Collector.
func (c *outboundCollector) Collect(ch chan<- prometheus.Metric) {
	snap := c.o.counter.Snapshot()
	for _, p := range safehttp.Purposes {
		for _, r := range safehttp.Results {
			ch <- prometheus.MustNewConstMetric(c.requests, prometheus.CounterValue,
				float64(snap.Get(p, r)), string(p), string(r))
		}
	}
	if c.o.routes == nil {
		return
	}
	// 経路名はプロキシの接続先 (host:port) か "workers"。認証情報は含まない。
	for _, st := range c.o.routes.Status(c.o.relay) {
		up := 1.0
		if st.Down || st.QuotaReached || st.Disabled {
			up = 0
		}
		ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, up, st.Name)
		if st.Name == safehttp.RelayRouteName {
			q := 0.0
			if st.QuotaReached {
				q = 1
			}
			ch <- prometheus.MustNewConstMetric(c.quota, prometheus.GaugeValue, q, st.Name)
		}
	}
}
