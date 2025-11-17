package sim

import "time"

// Client represents a bowling center visitor.
type Client struct {
	ID           int
	PlayDuration time.Duration
	MaxWait      time.Duration
	ArrivedAt    time.Time
}

// Assignment ties a client to a specific lane.
type Assignment struct {
	LaneID int
	Client Client
}

// LaneResult describes the completion of a client's game on a lane.
type LaneResult struct {
	LaneID     int
	ClientID   int
	StartedAt  time.Time
	FinishedAt time.Time
}

// StateSnapshot is a point-in-time view of the system.
type LaneStatus struct {
	ClientID      int       `json:"clientId"`
	StartedAt     time.Time `json:"startedAt"`
	DurationMilli int64     `json:"durationMs"`
}

type StateSnapshot struct {
	Timestamp      time.Time          `json:"timestamp"`
	WaitingIDs     []int              `json:"waiting"`
	Lanes          map[int]LaneStatus `json:"lanes"`     // laneID -> lane status
	Finished       []int              `json:"finished"`  // IDs of served clients
	Abandoned      []int              `json:"abandoned"` // IDs of clients who left
	QueueSize      int                `json:"queueSize"`
	TotalServed    int                `json:"totalServed"`
	TotalAbandoned int                `json:"totalAbandoned"`
}

// FinalStats aggregates counters for the full simulation.
type FinalStats struct {
	TotalClients int
	Served       int
	Abandoned    int
	AvgWait      time.Duration
	AvgPlay      time.Duration
}
