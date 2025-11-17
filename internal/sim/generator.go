package sim

import (
	"context"
	"math/rand"
	"time"
)

// StartClientGenerator spins up a goroutine that emits clients into the provided channel.
func StartClientGenerator(ctx context.Context, cfg Config, out chan<- Client) {
	go func() {
		defer close(out)
		rnd := rand.New(rand.NewSource(time.Now().UnixNano()))

		ticker := time.NewTicker(cfg.ArrivalInterval)
		defer ticker.Stop()

		for id := 1; id <= cfg.TotalClients; id++ {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				client := Client{
					ID:           id,
					PlayDuration: randDuration(rnd, cfg.MinPlayDuration, cfg.MaxPlayDuration),
					MaxWait:      randDuration(rnd, cfg.MinWaitTolerance, cfg.MaxWaitTolerance),
					ArrivedAt:    time.Now(),
				}
				out <- client
			}
		}
	}()
}

func randDuration(r *rand.Rand, min, max time.Duration) time.Duration {
	if max <= min {
		return min
	}
	delta := max - min
	return min + time.Duration(r.Int63n(int64(delta)))
}
