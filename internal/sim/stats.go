package sim

import (
	"context"
	"fmt"
)

// RunStatsCollector waits for the final stats and prints them.
func RunStatsCollector(ctx context.Context, stats <-chan FinalStats) {
	go func() {
		select {
		case <-ctx.Done():
			return
		case final, ok := <-stats:
			if !ok {
				return
			}
			fmt.Printf("\n=== Simulation finished ===\nTotal clients: %d\nServed: %d\nAbandoned: %d\nAverage wait: %s\nAverage play: %s\n",
				final.TotalClients, final.Served, final.Abandoned, final.AvgWait, final.AvgPlay)
		}
	}()
}
