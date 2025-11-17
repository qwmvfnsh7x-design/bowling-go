package sim

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// RunConsoleScoreboard streams readable snapshots to stdout.
func RunConsoleScoreboard(ctx context.Context, snapshots <-chan StateSnapshot) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case snap, ok := <-snapshots:
				if !ok {
					fmt.Println("Console scoreboard stopped.")
					return
				}
				renderSnapshot(snap)
			}
		}
	}()
}

func renderSnapshot(snap StateSnapshot) {
	var b strings.Builder
	b.WriteString("\n=== Bowling Center State ===\n")
	b.WriteString(fmt.Sprintf("Time: %s\n", snap.Timestamp.Format(time.RFC3339)))
	b.WriteString("Lanes:\n")
	if len(snap.Lanes) == 0 {
		b.WriteString("  (idle)\n")
	} else {
		laneIDs := make([]int, 0, len(snap.Lanes))
		for laneID := range snap.Lanes {
			laneIDs = append(laneIDs, laneID)
		}
		sort.Ints(laneIDs)
		for _, laneID := range laneIDs {
			status := snap.Lanes[laneID]
			elapsed := time.Since(status.StartedAt)
			duration := status.DurationMilli
			if duration <= 0 {
				duration = 1
			}
			progress := float64(elapsed.Milliseconds()) / float64(duration)
			if progress > 1 {
				progress = 1
			}
			b.WriteString(fmt.Sprintf("  Lane %d -> Client %d (%.0f%%)\n", laneID, status.ClientID, progress*100))
		}
	}
	b.WriteString(fmt.Sprintf("Queue (%d): %v\n", snap.QueueSize, snap.WaitingIDs))
	b.WriteString(fmt.Sprintf("Finished: %v\n", snap.Finished))
	b.WriteString(fmt.Sprintf("Abandoned: %v\n", snap.Abandoned))
	b.WriteString(fmt.Sprintf("Served total: %d | Abandoned total: %d\n", snap.TotalServed, snap.TotalAbandoned))
	fmt.Println(b.String())
}
