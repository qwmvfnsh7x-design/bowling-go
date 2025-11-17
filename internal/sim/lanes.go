package sim

import (
	"context"
	"sync"
	"time"
)

// StartLaneWorkers launches lane goroutines and arranges dispatching of assignments to the proper lane.
func StartLaneWorkers(ctx context.Context, cfg Config, assignments <-chan Assignment, results chan<- LaneResult) {
	var wg sync.WaitGroup
	wg.Add(cfg.LanePoolSize)

	laneInputs := make(map[int]chan Assignment, cfg.LanePoolSize)
	for laneID := 1; laneID <= cfg.LanePoolSize; laneID++ {
		laneCh := make(chan Assignment)
		laneInputs[laneID] = laneCh
		go func(id int, laneChan <-chan Assignment) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case assignment, ok := <-laneChan:
					if !ok {
						return
					}
					start := time.Now()
					time.Sleep(assignment.Client.PlayDuration)
					results <- LaneResult{
						LaneID:     id,
						ClientID:   assignment.Client.ID,
						StartedAt:  start,
						FinishedAt: time.Now(),
					}
				}
			}
		}(laneID, laneCh)
	}

	go func() {
		defer func() {
			for _, ch := range laneInputs {
				close(ch)
			}
		}()
		for assignment := range assignments {
			laneChan, ok := laneInputs[assignment.LaneID]
			if !ok {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case laneChan <- assignment:
			}
		}
	}()

	go func() {
		wg.Wait()
		close(results)
	}()
}
