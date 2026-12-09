package relay

import "github.com/prometheus/client_golang/prometheus"

// MetricsRegisterer is the subset of prometheus.Registerer the relay uses.
type MetricsRegisterer = prometheus.Registerer

type metrics struct {
	inbox       *prometheus.CounterVec
	verified    *prometheus.CounterVec
	relayed     *prometheus.CounterVec
	deliveries  *prometheus.CounterVec
	subscribers prometheus.Gauge
}

func newMetrics(reg MetricsRegisterer) *metrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	m := &metrics{
		inbox: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_inbox_requests_total",
			Help: "Inbox POSTs by admission result.",
		}, []string{"result"}),
		verified: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_inbox_verifications_total",
			Help: "Queued inbox activities by verification result.",
		}, []string{"result"}),
		relayed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_activities_relayed_total",
			Help: "Activities fanned out, by activity type.",
		}, []string{"type"}),
		deliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_deliveries_total",
			Help: "Delivery attempts by outcome.",
		}, []string{"outcome"}),
		subscribers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "relay_subscribers",
			Help: "Accepted subscribers in this process's snapshot.",
		}),
	}
	for _, c := range []prometheus.Collector{m.inbox, m.verified, m.relayed, m.deliveries, m.subscribers} {
		if err := reg.Register(c); err != nil {
			// 同一プロセスで Relay を作り直した場合 (テスト等) は既存の collector を使う。
			if are, ok := err.(prometheus.AlreadyRegisteredError); ok {
				switch v := are.ExistingCollector.(type) {
				case *prometheus.CounterVec:
					switch c {
					case m.inbox:
						m.inbox = v
					case m.verified:
						m.verified = v
					case m.relayed:
						m.relayed = v
					case m.deliveries:
						m.deliveries = v
					}
				case prometheus.Gauge:
					m.subscribers = v
				}
			}
		}
	}
	return m
}
