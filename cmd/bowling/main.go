package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"students-go/internal/sim"
	"students-go/internal/web"
)

func main() {
	cfg := sim.DefaultConfig()

	var (
		lanes     = flag.Int("lanes", cfg.LanePoolSize, "number of lanes")
		clients   = flag.Int("clients", cfg.TotalClients, "total clients to simulate")
		httpAddr  = flag.String("http", cfg.HTTPAddr, "http listen address")
		arrivalMs = flag.Int("arrival", int(cfg.ArrivalInterval.Milliseconds()), "arrival interval in ms")
	)
	flag.Parse()

	cfg.LanePoolSize = *lanes
	cfg.TotalClients = *clients
	cfg.HTTPAddr = *httpAddr
	cfg.ArrivalInterval = parseDurationMs(*arrivalMs)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	simulator := sim.NewSimulator(cfg)
	outputs, err := simulator.Run(ctx)
	if err != nil {
		log.Fatalf("failed to start simulator: %v", err)
	}

	sim.RunConsoleScoreboard(ctx, outputs.ConsoleSnapshots)
	sim.RunStatsCollector(ctx, outputs.Stats)

	server := web.NewServer()
	server.StreamSnapshots(ctx, outputs.WebSnapshots)

	go func() {
		if err := server.Run(ctx, cfg.HTTPAddr); err != nil {
			log.Printf("http server error: %v", err)
			cancel()
		}
	}()

	fmt.Printf("Open http://localhost%s to watch the dashboard.\n", cfg.HTTPAddr)
	<-ctx.Done()
	fmt.Println("Shutting down...")
}

func parseDurationMs(ms int) time.Duration {
	if ms <= 0 {
		ms = 500
	}
	return time.Duration(ms) * time.Millisecond
}
