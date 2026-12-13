// Command evcharge runs the EV charging network.
//
//	evcharge migrate                  apply schema migrations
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
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"evcharge/internal/api"
	"evcharge/internal/app"
	"evcharge/internal/booking"
	"evcharge/internal/db"
	"evcharge/internal/osm"
	"evcharge/internal/seed"
	"evcharge/web"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: evcharge migrate | seed [-map luxembourg|grid] | import-osm -in raw.json -out map.json -name N | serve [-addr :8080] [-workers 4] | lab [-n 20] [-charger 1]")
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
	if cmd == "import-osm" { // needs no database
		return importOSM(args)
	}
	pool, err := db.Open(ctx, db.URL())
	if err != nil {
		return err
	}
	defer pool.Close()

	switch cmd {
	case "migrate":
		return db.Migrate(ctx, pool)

	case "seed":
		fs := flag.NewFlagSet("seed", flag.ExitOnError)
		mapName := fs.String("map", seed.DefaultMap, "region: an embedded OSM map (luxembourg) or grid")
		_ = fs.Parse(args)
		if err := db.Migrate(ctx, pool); err != nil {
			return err
		}
		return seed.Seed(ctx, pool, *mapName)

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
