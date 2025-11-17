package sim

import (
	"context"
	"time"
)

type manager struct {
	cfg         Config
	arrivals    <-chan Client
	assignments chan<- Assignment
	results     <-chan LaneResult
	consoleOut  chan<- StateSnapshot
	webOut      chan<- StateSnapshot
	statsOut    chan<- FinalStats
	ctx         context.Context

	queue          []Client
	active         map[int]activeAssignment
	freeLanes      []int
	totalClients   int
	served         int
	abandoned      int
	waitSum        time.Duration
	playSum        time.Duration
	finishedIDs    []int
	abandonedIDs   []int
	arrivalsClosed bool
	completed      bool
}

type activeAssignment struct {
	client    Client
	startedAt time.Time
}

func newManager(ctx context.Context, cfg Config, arrivals <-chan Client, assignments chan<- Assignment, results <-chan LaneResult,
	consoleOut chan<- StateSnapshot, webOut chan<- StateSnapshot, statsOut chan<- FinalStats) *manager {
	free := make([]int, cfg.LanePoolSize)
	for i := range free {
		free[i] = i + 1
	}
	return &manager{
		cfg:         cfg,
		arrivals:    arrivals,
		assignments: assignments,
		results:     results,
		consoleOut:  consoleOut,
		webOut:      webOut,
		statsOut:    statsOut,
		ctx:         ctx,
		queue:       make([]Client, 0),
		active:      make(map[int]activeAssignment),
		freeLanes:   free,
	}
}

func (m *manager) run() {
	for {
		m.dropExpiredClients()

		select {
		case <-m.ctx.Done():
			m.finish()
			return
		case client, ok := <-m.arrivals:
			if !ok {
				m.arrivalsClosed = true
				m.tryComplete()
				continue
			}
			m.totalClients++
			m.handleNewClient(client)
		case result, ok := <-m.results:
			if !ok {
				// Lanes already shut down.
				m.tryComplete()
				continue
			}
			m.handleLaneResult(result)
		}

		m.emitSnapshot()
		m.tryComplete()
	}
}

func (m *manager) handleNewClient(client Client) {
	if len(m.freeLanes) > 0 {
		m.assignClientToFreeLane(client)
		return
	}
	m.queue = append(m.queue, client)
}

func (m *manager) assignClientToFreeLane(client Client) {
	if len(m.freeLanes) == 0 {
		m.queue = append(m.queue, client)
		return
	}
	laneID := m.freeLanes[0]
	m.freeLanes = m.freeLanes[1:]
	m.waitSum += time.Since(client.ArrivedAt)
	m.active[laneID] = activeAssignment{
		client:    client,
		startedAt: time.Now(),
	}
	m.assignments <- Assignment{
		LaneID: laneID,
		Client: client,
	}
}

func (m *manager) handleLaneResult(result LaneResult) {
	delete(m.active, result.LaneID)
	m.served++
	m.finishedIDs = append(m.finishedIDs, result.ClientID)
	m.playSum += result.FinishedAt.Sub(result.StartedAt)
	if !m.assignNextInQueue(result.LaneID) {
		m.freeLanes = append(m.freeLanes, result.LaneID)
	}
}

func (m *manager) assignNextInQueue(laneID int) bool {
	for len(m.queue) > 0 {
		client := m.queue[0]
		m.queue = m.queue[1:]
		waited := time.Since(client.ArrivedAt)
		if waited > client.MaxWait {
			m.abandoned++
			m.abandonedIDs = append(m.abandonedIDs, client.ID)
			continue
		}
		m.waitSum += waited
		m.active[laneID] = activeAssignment{
			client:    client,
			startedAt: time.Now(),
		}
		m.assignments <- Assignment{
			LaneID: laneID,
			Client: client,
		}
		return true
	}
	return false
}

func (m *manager) dropExpiredClients() {
	for len(m.queue) > 0 {
		client := m.queue[0]
		if time.Since(client.ArrivedAt) <= client.MaxWait {
			break
		}
		m.queue = m.queue[1:]
		m.abandoned++
		m.abandonedIDs = append(m.abandonedIDs, client.ID)
	}
}

func (m *manager) emitSnapshot() {
	snap := StateSnapshot{
		Timestamp:      time.Now(),
		Lanes:          make(map[int]LaneStatus, len(m.active)),
		WaitingIDs:     make([]int, len(m.queue)),
		Finished:       append([]int(nil), m.finishedIDs...),
		Abandoned:      append([]int(nil), m.abandonedIDs...),
		QueueSize:      len(m.queue),
		TotalServed:    m.served,
		TotalAbandoned: m.abandoned,
	}
	for laneID, active := range m.active {
		snap.Lanes[laneID] = LaneStatus{
			ClientID:      active.client.ID,
			StartedAt:     active.startedAt,
			DurationMilli: active.client.PlayDuration.Milliseconds(),
		}
	}
	for i, client := range m.queue {
		snap.WaitingIDs[i] = client.ID
	}

	select {
	case m.consoleOut <- snap:
	default:
	}
	select {
	case m.webOut <- snap:
	default:
	}
}

func (m *manager) tryComplete() {
	if m.completed {
		return
	}
	if m.arrivalsClosed && len(m.queue) == 0 && len(m.active) == 0 {
		m.finish()
	}
}

func (m *manager) finish() {
	if m.completed {
		return
	}
	m.completed = true
	final := FinalStats{
		TotalClients: m.totalClients,
		Served:       m.served,
		Abandoned:    m.abandoned,
	}
	if m.served > 0 {
		final.AvgWait = m.waitSum / time.Duration(m.served)
		final.AvgPlay = m.playSum / time.Duration(m.served)
	}
	select {
	case m.statsOut <- final:
	default:
	}
	close(m.consoleOut)
	close(m.webOut)
	close(m.statsOut)
	close(m.assignments)
}
