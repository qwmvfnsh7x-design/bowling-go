package sim

import (
	"context"
	"fmt"
)

// Outputs exposes the simulator channels for consumers.
type Outputs struct {
	ConsoleSnapshots <-chan StateSnapshot
	WebSnapshots     <-chan StateSnapshot
	Stats            <-chan FinalStats
}

// Simulator wires together all components and runs the full system.
type Simulator struct {
	cfg Config
}

// NewSimulator constructs Simulator with provided config.
func NewSimulator(cfg Config) *Simulator {
	return &Simulator{cfg: cfg}
}

// Run executes the simulation until completion or context cancellation.
func (s *Simulator) Run(ctx context.Context) (Outputs, error) {
	arrivals := make(chan Client)
	assignments := make(chan Assignment)
	results := make(chan LaneResult)
	consoleSnaps := make(chan StateSnapshot, 8)
	webSnaps := make(chan StateSnapshot, 8)
	statsChan := make(chan FinalStats, 1)

	StartClientGenerator(ctx, s.cfg, arrivals)

	StartLaneWorkers(ctx, s.cfg, assignments, results)

	mgr := newManager(ctx, s.cfg, arrivals, assignments, results, consoleSnaps, webSnaps, statsChan)
	go mgr.run()

	fmt.Printf("Simulator started with %d lanes and %d clients.\n", s.cfg.LanePoolSize, s.cfg.TotalClients)
	return Outputs{
		ConsoleSnapshots: consoleSnaps,
		WebSnapshots:     webSnaps,
		Stats:            statsChan,
	}, nil
}
