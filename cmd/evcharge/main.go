// Command evcharge runs the EV charging network.
//
//	evcharge migrate [up|down -steps N|status]  apply, revert or list migrations
//	evcharge seed [-map luxembourg]   reset data and build the demo region (or -map grid)
//	evcharge import-osm -in f -out f  convert an Overpass JSON extract into a map file
//	evcharge serve [-addr :8080]      API, dashboard, simulator, workers, scheduler
//	evcharge lab [-n 20] [-charger 1] run the double-booking experiment
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"evcharge/internal/api"
	"evcharge/internal/app"
	"evcharge/internal/auth"
	"evcharge/internal/booking"
	"evcharge/internal/db"
	"evcharge/internal/logx"
	"evcharge/internal/osm"
	"evcharge/internal/payments"
	"evcharge/internal/ratelimit"
	"evcharge/internal/seed"
	"evcharge/web"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: evcharge migrate [up|down -steps N|status] | seed [-map luxembourg|grid] | import-osm -in raw.json -out map.json -name N | serve [-addr :8080] [-workers 4] | lab [-n 20] [-charger 1] | healthcheck")
		os.Exit(2)
	}
	// LOG_FORMAT=json for log collectors; LOG_LEVEL=debug|info|warn|error.
	var level slog.Level
	_ = level.UnmarshalText([]byte(os.Getenv("LOG_LEVEL")))
	logx.Setup(os.Stderr, os.Getenv("LOG_FORMAT") == "json", level)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1], os.Args[2:]); err != nil {
		slog.Error(os.Args[1]+" failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cmd string, args []string) error {
	if cmd == "import-osm" { // needs no database
		return importOSM(args)
	}
	if cmd == "healthcheck" { // for Docker HEALTHCHECK: the image has no curl
		fs := flag.NewFlagSet("healthcheck", flag.ExitOnError)
		// Same port serve listens on ($ADDR), so changing it can't break the check.
		port := "8080"
		if _, p, err := net.SplitHostPort(os.Getenv("ADDR")); err == nil && p != "" {
			port = p
		}
		url := fs.String("url", "http://127.0.0.1:"+port+"/healthz", "health URL")
		_ = fs.Parse(args)
		c := &http.Client{Timeout: 3 * time.Second}
		resp, err := c.Get(*url)
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			return fmt.Errorf("%s answered %s", *url, resp.Status)
		}
		return nil
	}
	pool, err := db.Open(ctx, db.URL())
	if err != nil {
		return err
	}
	defer pool.Close()

	switch cmd {
	case "migrate":
		// migrate [up] | down [-steps 1] | status
		sub := "up"
		if len(args) > 0 {
			sub, args = args[0], args[1:]
		}
		switch sub {
		case "up":
			return db.Migrate(ctx, pool)
		case "down":
			fs := flag.NewFlagSet("migrate down", flag.ExitOnError)
			steps := fs.Int("steps", 1, "how many migrations to revert")
			_ = fs.Parse(args)
			return db.MigrateDown(ctx, pool, *steps)
		case "status":
			st, err := db.Status(ctx, pool)
			if err != nil {
				return err
			}
			for _, m := range st {
				mark := "pending"
				if m.Applied {
					mark = "applied"
				}
				fmt.Printf("%04d  %-8s %s\n", m.Version, mark, m.Name)
			}
			return nil
		}
		return fmt.Errorf("unknown migrate command %q (want up, down or status)", sub)

	case "seed":
		fs := flag.NewFlagSet("seed", flag.ExitOnError)
		mapName := fs.String("map", seed.DefaultMap, "region: an embedded OSM map (luxembourg) or grid")
		creds := fs.String("credentials", "data/demo-credentials.txt", `file to write the demo logins to ("-" for stdout)`)
		_ = fs.Parse(args)
		if err := db.Migrate(ctx, pool); err != nil {
			return err
		}
		return seed.Seed(ctx, pool, *mapName, *creds)

	case "serve":
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		addr := fs.String("addr", envOr("ADDR", "127.0.0.1:8080"), "listen address (or $ADDR)")
		opsAddr := fs.String("ops-addr", "", "separate listener for /metrics and /debug/pprof, e.g. 127.0.0.1:9090 (keep it private)")
		workers := fs.Int("workers", 4, "job workers")
		mockPay := fs.Bool("mock-payments", false, "serve the built-in MockPay provider: anyone can mark a checkout paid (development only)")
		secure := fs.Bool("secure-cookies", false, "mark the session cookie Secure (use behind HTTPS)")
		trustProxy := fs.Bool("trust-proxy", false, "trust X-Forwarded-For (only behind your own proxy)")
		drain := fs.Duration("drain", 0, "on shutdown, fail /readyz for this long before closing (time for a load balancer to notice)")
		_ = fs.Parse(args)
		// The secret shared with the payment provider. Without one, the mock
		// provider gets a random secret for this run; a real provider needs
		// PAYMENT_WEBHOOK_SECRET set.
		secret := []byte(os.Getenv("PAYMENT_WEBHOOK_SECRET"))
		if len(secret) == 0 {
			if !*mockPay {
				return errors.New("set PAYMENT_WEBHOOK_SECRET (or run with -mock-payments)")
			}
			secret = []byte(auth.RandomToken(32))
		}
		if err := db.Migrate(ctx, pool); err != nil {
			return err
		}
		a, err := app.New(ctx, pool, *workers)
		if err != nil {
			return err
		}
		a.Payments.CheckoutBase = os.Getenv("PAYMENT_CHECKOUT_URL")
		apiSrv := &api.Server{App: a, Static: web.FS, Auth: a.Auth, Payments: a.Payments,
			WebhookSecret: secret, SecureCookies: *secure, TrustProxy: *trustProxy,
			MetricsToken: os.Getenv("METRICS_TOKEN"), LimitStore: &ratelimit.PGStore{DB: pool}}
		if *mockPay {
			// Checkout and return links are relative: MockPay is served by this
			// same server, so the browser stays on whatever host it used and
			// keeps its session cookie. The webhook is server to server.
			a.Payments.CheckoutBase = "/mockpay/"
			// The webhook goes to this instance's own listener: behind a proxy
			// the public URL may not be reachable from inside, and any
			// instance can process any webhook.
			apiSrv.Mock = &payments.MockProvider{Payments: a.Payments, Secret: secret,
				WebhookURL: selfURL(*addr) + "/api/webhooks/payments", ReturnURL: "/"}
			slog.Warn("MockPay is on: checkouts are simulated. Turn it off with -mock-payments=false in production.")
		}
		srv := &http.Server{Addr: *addr, Handler: apiSrv.Routes(),
			ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute}
		appDone := make(chan struct{})
		go func() { a.Run(ctx); close(appDone) }()
		serveErr := make(chan error, 1)
		go func() { serveErr <- srv.ListenAndServe() }()
		var opsSrv *http.Server
		if *opsAddr != "" {
			opsSrv = &http.Server{Addr: *opsAddr, Handler: apiSrv.OpsHandler(), ReadHeaderTimeout: 5 * time.Second}
			go func() { serveErr <- opsSrv.ListenAndServe() }()
			slog.Info("ops listener (metrics, pprof)", "url", "http://"+*opsAddr)
		}
		slog.Info("listening", "url", "http://"+*addr)
		select {
		case err := <-serveErr:
			return err // couldn't listen, e.g. the port is taken
		case <-ctx.Done():
		}

		// Shutdown, in order: stop being ready, let in-flight requests finish,
		// then wait for the workers to finish their current jobs and the
		// telemetry buffer to flush. ctx is already cancelled, so workers
		// claim nothing new.
		slog.Info("shutting down")
		apiSrv.BeginShutdown()
		// Close each connection after its current response. A proxy that
		// keeps connections open for reuse would otherwise still hold some
		// when this process exits, and requests it then sends on them go
		// nowhere: they hang until the proxy times out. With keep-alive off
		// the proxy opens new connections, which are refused once the
		// listener closes, and it retries those on another instance.
		srv.SetKeepAlivesEnabled(false)
		time.Sleep(*drain)
		sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := srv.Shutdown(sctx); err != nil {
			slog.Warn("http shutdown", "err", err)
		}
		if opsSrv != nil {
			_ = opsSrv.Shutdown(sctx)
		}
		select {
		case <-appDone:
		case <-time.After(30 * time.Second):
			slog.Warn("background work didn't stop within 30 s")
		}
		slog.Info("stopped")
		return nil

	case "lab":
		fs := flag.NewFlagSet("lab", flag.ExitOnError)
		n := fs.Int("n", 20, "concurrent bookers")
		charger := fs.Int("charger", 1, "charger id to fight over")
		_ = fs.Parse(args)
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "STRATEGY\tOK\tREJECTED\tRETRIES\tERRORS\tDOUBLE-BOOKED\tMS\tVERDICT")
		for _, st := range booking.Strategies {
			r, err := booking.RunLab(ctx, pool, st, *charger, 4, *n)
			if err != nil {
				return err
			}
			fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%d\t%.0f\t%s\n", r.Strategy, r.Succeeded, r.Rejected,
				r.Retries, r.OtherErrors, r.DoubleBooked, r.Millis, r.Verdict)
		}
		return tw.Flush()
	}
	return fmt.Errorf("unknown command %q", cmd)
}

// selfURL is how this process reaches its own listener.
func selfURL(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + addr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func importOSM(args []string) error {
	fs := flag.NewFlagSet("import-osm", flag.ExitOnError)
	in := fs.String("in", "", "Overpass JSON file(s), comma-separated")
	out := fs.String("out", "", "map file to write, e.g. internal/osm/maps/luxembourg.json")
	name := fs.String("name", "", "region name shown in the app")
	_ = fs.Parse(args)
	if *in == "" || *out == "" || *name == "" {
		return errors.New("import-osm needs -in, -out and -name")
	}
	var inputs []io.Reader
	for _, path := range strings.Split(*in, ",") {
		f, err := os.Open(strings.TrimSpace(path))
		if err != nil {
			return err
		}
		defer f.Close()
		inputs = append(inputs, f)
	}
	m, err := osm.Import(inputs, osm.ImportOptions{Name: *name,
		Source: "© OpenStreetMap contributors, ODbL. Imported " + time.Now().Format("2006-01-02")})
	if err != nil {
		return err
	}
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if err := os.WriteFile(*out, body, 0o644); err != nil {
		return err
	}
	fmt.Printf("%s: %d nodes, %d directed edges, %d places, %.0f kB\n", *name, len(m.Nodes), len(m.Edges), len(m.Places), float64(len(body))/1024)
	return nil
}
