// Command evcharge runs the EV charging network.
//
//	evcharge migrate                  apply schema migrations
//	evcharge seed                     reset data and build the demo region
//	evcharge serve [-addr :8080]      API, dashboard, simulator, workers, scheduler
//	evcharge lab [-n 20] [-charger 1] run the double-booking experiment
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"evcharge/internal/api"
	"evcharge/internal/app"
	"evcharge/internal/booking"
	"evcharge/internal/db"
	"evcharge/internal/seed"
	"evcharge/web"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: evcharge migrate | seed | serve [-addr :8080] [-workers 4] | lab [-n 20] [-charger 1]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1], os.Args[2:]); err != nil {
		slog.Error(os.Args[1]+" failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cmd string, args []string) error {
	pool, err := db.Open(ctx, db.URL())
	if err != nil {
		return err
	}
	defer pool.Close()

	switch cmd {
	case "migrate":
		return db.Migrate(ctx, pool)

	case "seed":
		if err := db.Migrate(ctx, pool); err != nil {
			return err
		}
		return seed.Seed(ctx, pool)

	case "serve":
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		addr := fs.String("addr", "127.0.0.1:8080", "listen address")
		workers := fs.Int("workers", 4, "job workers")
		_ = fs.Parse(args)
		if err := db.Migrate(ctx, pool); err != nil {
			return err
		}
		a, err := app.New(ctx, pool, *workers)
		if err != nil {
			return err
		}
		srv := &http.Server{Addr: *addr, Handler: (&api.Server{App: a, Static: web.FS}).Routes(),
			ReadHeaderTimeout: 5 * time.Second}
		go func() {
			<-ctx.Done()
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(sctx)
		}()
		go a.Run(ctx)
		slog.Info("listening", "url", "http://"+*addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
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
