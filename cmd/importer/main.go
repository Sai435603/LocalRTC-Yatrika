package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/gtfs"
	"github.com/localrtc/yatrika/internal/repository"
)

func main() {
	cfgPath := flag.String("config", os.Getenv("YATRIKA_CONFIG"), "path to YAML config file")
	mode := flag.String("mode", "gtfs", "import mode: gtfs | csv")
	csvKind := flag.String("kind", "", "CSV kind when mode=csv: routes | stops | route_stops | schedules")
	filePath := flag.String("file", "", "path to GTFS .zip or .csv file")
	flag.Parse()

	if *filePath == "" {
		fmt.Fprintln(os.Stderr, "error: -file is required")
		os.Exit(1)
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	pool, err := repository.NewPool(ctx, cfg.Database)
	if err != nil {
		fmt.Fprintf(os.Stderr, "database error: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()

	data, err := os.ReadFile(*filePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read file error: %v\n", err)
		os.Exit(1)
	}

	imp := gtfs.NewImporter(pool)
	var report *gtfs.ImportReport
	switch *mode {
	case "gtfs":
		report, err = imp.ImportZip(ctx, data)
	case "csv":
		if *csvKind == "" {
			fmt.Fprintln(os.Stderr, "error: -kind is required for csv mode")
			os.Exit(1)
		}
		report, err = imp.ImportCSV(ctx, *csvKind, data)
	default:
		fmt.Fprintf(os.Stderr, "error: unsupported mode %q\n", *mode)
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "import failed: %v\n", err)
		os.Exit(1)
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(report)
}
