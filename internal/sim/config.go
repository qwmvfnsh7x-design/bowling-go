package sim

import "time"

// Config defines runtime parameters for the simulation.
type Config struct {
	LanePoolSize     int
	TotalClients     int
	ArrivalInterval  time.Duration
	MinPlayDuration  time.Duration
	MaxPlayDuration  time.Duration
	MinWaitTolerance time.Duration
	MaxWaitTolerance time.Duration
	HTTPAddr         string
}

// DefaultConfig returns baseline values suitable for demo purposes.
func DefaultConfig() Config {
	return Config{
		LanePoolSize:     5,
		TotalClients:     40,
		ArrivalInterval:  450 * time.Millisecond,
		MinPlayDuration:  4 * time.Second,
		MaxPlayDuration:  9 * time.Second,
		MinWaitTolerance: 4 * time.Second,
		MaxWaitTolerance: 10 * time.Second,
		HTTPAddr:         ":8080",
	}
}
