// Package cli implements the relay command line: serve and admin commands.
package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/elythia-network/mkq"
	"github.com/elythia-network/mkq/observability/promadapter"
	"github.com/elythia-network/mkq/observability/slogadapter"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/spf13/cobra"

	"github.com/elythia-network/mkq-relay/internal/config"
	"github.com/elythia-network/mkq-relay/internal/relay"
	"github.com/elythia-network/mkq-relay/internal/server"
	"github.com/elythia-network/mkq-relay/internal/store"
)

// NewRoot returns the root command.
func NewRoot() *cobra.Command {
	root := &cobra.Command{
		Use:           "relay",
		Short:         "High-throughput ActivityPub relay built on mkq",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       relay.Version,
	}
	root.AddCommand(serveCmd(), subscriberCmd(), domainCmd())
	return root
}

// Execute runs the CLI and exits with a non-zero status on error.
func Execute() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := NewRoot().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func newLogger(cfg *config.Config) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
}

// env bundles what every command opens.
type env struct {
	cfg   *config.Config
	log   *slog.Logger
	store *store.Store
	relay *relay.Relay
}

func (e *env) close() {
	if e.relay != nil {
		_ = e.relay.Close()
	}
	if e.store != nil {
		_ = e.store.Close()
	}
}

// open loads config and the store; withRelay also connects Redis and loads
// the actor key (needed to send Accept / Reject and to notify `serve`).
func open(ctx context.Context, withRelay bool, opts relay.Options) (*env, error) {
	cfg, err := config.Load(withRelay)
	if err != nil {
		return nil, err
	}
	e := &env{cfg: cfg, log: newLogger(cfg)}
	if e.store, err = store.Open(cfg.DBPath); err != nil {
		return nil, err
	}
	if !withRelay {
		return e, nil
	}
	key, err := relay.LoadOrCreateKey(cfg.KeyPath, cfg.KeyID())
	if err != nil {
		e.close()
		return nil, err
	}
	if e.relay, err = relay.New(ctx, cfg, e.store, key, e.log, opts); err != nil {
		e.close()
		return nil, err
	}
	return e, nil
}

func serveCmd() *cobra.Command {
	var web, workers bool
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP server and queue workers",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !web && !workers {
				return errors.New("nothing to run: both --web and --workers are false")
			}
			ctx := cmd.Context()
			reg := prometheus.DefaultRegisterer
			// mkq の構造化ログとメトリクスは opt-in なので、ここで配線する。
			cfg, err := config.Load(true)
			if err != nil {
				return err
			}
			e, err := open(ctx, true, relay.Options{
				Metrics: reg,
				MkqConfig: mkq.Config{
					Logger:  slogadapter.New(newLogger(cfg)),
					Metrics: promadapter.New(reg),
				},
			})
			if err != nil {
				return err
			}
			defer e.close()

			if err := e.relay.Start(ctx, workers); err != nil {
				return err
			}

			errCh := make(chan error, 2)
			var servers []*http.Server
			if web {
				srv := &http.Server{
					Addr:              e.cfg.Listen,
					Handler:           server.Handler(e.relay),
					ReadHeaderTimeout: 10 * time.Second,
					ReadTimeout:       30 * time.Second,
					WriteTimeout:      30 * time.Second,
					IdleTimeout:       120 * time.Second,
				}
				servers = append(servers, srv)
				go func() { errCh <- listen(srv) }()
				e.log.Info("listening", "addr", e.cfg.Listen, "domain", e.cfg.Domain)
			}
			if e.cfg.MetricsListen != "" && e.cfg.MetricsListen != "off" {
				mux := http.NewServeMux()
				mux.Handle("GET /metrics", promhttp.Handler())
				msrv := &http.Server{Addr: e.cfg.MetricsListen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
				servers = append(servers, msrv)
				go func() { errCh <- listen(msrv) }()
				e.log.Info("metrics listening", "addr", e.cfg.MetricsListen)
			}
			e.log.Info("relay started", "web", web, "workers", workers,
				"approval", e.cfg.ApprovalMode, "allowlist", e.cfg.AllowlistMode)

			var runErr error
			select {
			case <-ctx.Done():
			case runErr = <-errCh:
			}
			e.log.Info("shutting down")
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			for _, s := range servers {
				_ = s.Shutdown(shutdownCtx)
			}
			return errors.Join(runErr, e.relay.Stop(shutdownCtx))
		},
	}
	cmd.Flags().BoolVar(&web, "web", true, "serve HTTP")
	cmd.Flags().BoolVar(&workers, "workers", true, "run queue workers")
	return cmd
}

func listen(srv *http.Server) error {
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func subscriberCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "subscriber", Short: "Manage subscribed instances"}

	var status string
	list := &cobra.Command{
		Use:   "list",
		Short: "List subscribers",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			e, err := open(cmd.Context(), false, relay.Options{})
			if err != nil {
				return err
			}
			defer e.close()
			subs, err := e.store.ListSubscribers(cmd.Context(), store.Status(status))
			if err != nil {
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "DOMAIN\tKIND\tSTATUS\tINBOX\tSINCE")
			for _, s := range subs {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", s.Domain, s.Kind, s.Status, s.InboxURL, s.CreatedAt.Format(time.DateOnly))
			}
			return tw.Flush()
		},
	}
	list.Flags().StringVar(&status, "status", "", "filter by status (pending|accepted)")

	accept := mutating("accept <domain>", "Approve a pending subscription and send Accept",
		func(ctx context.Context, e *env, domain string) (string, error) {
			sub, err := e.relay.AcceptSubscriber(ctx, domain)
			return "accepted " + sub.Domain, err
		})
	rejectCmd := mutating("reject <domain>", "Reject a pending subscription (sends Reject)",
		func(ctx context.Context, e *env, domain string) (string, error) {
			sub, err := e.store.GetSubscriber(ctx, domain)
			if err != nil {
				return "", err
			}
			if sub.Status != store.StatusPending {
				return "", fmt.Errorf("%s is not pending; use `subscriber remove`", sub.Domain)
			}
			_, err = e.relay.RemoveSubscriber(ctx, domain)
			return "rejected " + sub.Domain, err
		})
	remove := mutating("remove <domain>", "Remove a subscriber (sends Reject)",
		func(ctx context.Context, e *env, domain string) (string, error) {
			sub, err := e.relay.RemoveSubscriber(ctx, domain)
			return "removed " + sub.Domain, err
		})
	cmd.AddCommand(list, accept, rejectCmd, remove)
	return cmd
}

func domainCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "domain", Short: "Manage domain block / allow rules"}

	var rule string
	list := &cobra.Command{
		Use:   "list",
		Short: "List domain rules",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			e, err := open(cmd.Context(), false, relay.Options{})
			if err != nil {
				return err
			}
			defer e.close()
			rules, err := e.store.ListRules(cmd.Context(), store.Rule(rule))
			if err != nil {
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "DOMAIN\tRULE\tREASON\tSINCE")
			for _, r := range rules {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", r.Domain, r.Rule, r.Reason, r.CreatedAt.Format(time.DateOnly))
			}
			return tw.Flush()
		},
	}
	list.Flags().StringVar(&rule, "rule", "", "filter by rule (block|allow)")

	var reason string
	block := mutating("block <domain>", "Block a domain and its subdomains (removes their subscriptions)",
		func(ctx context.Context, e *env, domain string) (string, error) {
			removed, err := e.relay.BlockDomain(ctx, domain, reason)
			return fmt.Sprintf("blocked %s (removed subscribers: %v)", store.NormalizeDomain(domain), removed), err
		})
	block.Flags().StringVar(&reason, "reason", "", "note why the domain is blocked")

	unblock := mutating("unblock <domain>", "Remove a block rule",
		ruleRemover(store.RuleBlock, "unblocked"))
	allow := mutating("allow <domain>", "Allow a domain (used in allowlist mode)",
		func(ctx context.Context, e *env, domain string) (string, error) {
			if _, err := e.store.AddRule(ctx, domain, store.RuleAllow, ""); err != nil {
				return "", err
			}
			e.relay.NotifyStateChanged(ctx)
			return "allowed " + store.NormalizeDomain(domain), nil
		})
	disallow := mutating("disallow <domain>", "Remove an allow rule",
		ruleRemover(store.RuleAllow, "disallowed"))

	cmd.AddCommand(list, block, unblock, allow, disallow)
	return cmd
}

func ruleRemover(rule store.Rule, verb string) func(context.Context, *env, string) (string, error) {
	return func(ctx context.Context, e *env, domain string) (string, error) {
		if err := e.store.RemoveRule(ctx, domain, rule); err != nil {
			return "", err
		}
		e.relay.NotifyStateChanged(ctx)
		return verb + " " + store.NormalizeDomain(domain), nil
	}
}

// mutating builds a one-argument command that needs the full relay
// (Redis + key) to notify running servers and send activities.
func mutating(use, short string, fn func(context.Context, *env, string) (string, error)) *cobra.Command {
	return &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			e, err := open(cmd.Context(), true, relay.Options{Metrics: prometheus.NewRegistry()})
			if err != nil {
				return err
			}
			defer e.close()
			msg, err := fn(cmd.Context(), e, args[0])
			if errors.Is(err, store.ErrNotFound) {
				return fmt.Errorf("%s: not found", args[0])
			}
			if err != nil {
				return err
			}
			fmt.Fprintln(cmd.OutOrStdout(), msg)
			return nil
		},
	}
}
