# Bowling Center Simulation – Technical Specification

## 1. Overview
Goal: build a Go-based simulation of a bowling center where clients arrive over time, a manager assigns them to a fixed pool of lanes, and both a console scoreboard and a web UI show live state. The system must highlight idiomatic concurrency with goroutines, channels, and safe shutdown.

## 2. Functional Scope
- Sequential client generation with per-client play duration and max wait tolerance.
- Manager keeps FIFO queue, assigns clients to free lanes, tracks stats (waiting, playing, finished, abandoned).
- Lanes process games concurrently and report completion.
- Scoreboard: console log stream that reflects latest state snapshot.
- Web UI: browser dashboard fed via server-sent events (SSE) or WebSocket.
- Simulation ends after all clients processed (served or abandoned) and stats printed.

Out of scope (optional/stretch):
- Persistence, multi-day scheduling, complex pricing or scoring.
- Authentication or multi-center federation.

## 3. High-Level Architecture
Components run as dedicated goroutines and interact through typed channels.

```
Client Generator -> clientArrivals -> Manager -> laneAssignments -> Lane Workers
                                                   ^
                                                   | laneDone
Manager -> stateUpdates -> Console Scoreboard
Manager -> webBroadcast -> State Hub -> Web subscribers (SSE/WS)
Manager -> statsChan -> Stats Collector -> Final report
```

## 4. Components
### 4.1 Client Generator
- Configurable rate or scripted arrivals (e.g., deterministic slice for demo).
- Emits `Client` structs into `clientArrivals` channel and closes it when done.
- Optionally randomizes play durations and wait tolerances within bounds.

### 4.2 Manager
- Owns queue (slice) and map `laneID -> Client`.
- On new client: assign immediately if lane free; otherwise enqueue.
- On `laneDone`: mark lane free, increment finished stats, pull next client if queue non-empty.
- Validates wait timeout: when dequeueing, drop client if `now - ArrivedAt > MaxWait`, increment abandoned.
- Emits `StateSnapshot` after each state change to both console and web hubs.
- Detects completion: after `clientArrivals` closed, queue empty, and all lanes idle, emits `FinalStats`, closes broadcast channels, and stops.

### 4.3 Lane Workers
- Number of goroutines equals constant `LanePoolSize`.
- Each worker listens on `laneAssignments` for `Assignment {LaneID, Client}`.
- Upon assignment, sleep for client's `PlayDuration`, then send `LaneResult` to `laneDone`.
- Exit cleanly when `laneAssignments` closed and outstanding job finished.

### 4.4 Console Scoreboard
- Goroutine consuming `stateUpdates`; formats snapshots into readable console output (lanes, queue, counters).
- Stops when channel closed.

### 4.5 Web State Hub
- Maintains registered clients (channels or `*websocket.Conn` wrappers).
- Receives snapshots from `webBroadcast`; fan-out to all subscribers with buffering/back-pressure handling.
- Supports register/unregister commands to avoid leaking goroutines.

### 4.6 HTTP/Web UI
- HTTP server (`net/http`) serving:
  - `GET /`: static HTML + JS assets.
  - `GET /stream`: SSE endpoint (or `/ws` for WebSocket). SSE default for simplicity.
- Front-end features:
  - Live lane table (lane id, status, client ID, elapsed).
  - Queue list with wait times.
  - Counters: waiting, playing, finished, abandoned.
  - Final summary banner when simulation ends.
- Lightweight tooling: vanilla JS or minimal framework; assets embedded via `go:embed`.

### 4.7 Stats Collector
- Waits on `statsChan` for `FinalStats`, prints structured summary, maybe export JSON.

## 5. Data Structures
```go
type Client struct {
    ID         int
    PlayDuration time.Duration
    MaxWait    time.Duration
    ArrivedAt  time.Time
}

type Assignment struct {
    LaneID int
    Client Client
}

type LaneResult struct {
    LaneID     int
    ClientID   int
    StartedAt  time.Time
    FinishedAt time.Time
}

type StateSnapshot struct {
    Timestamp  time.Time
    WaitingIDs []int
    Playing    map[int]int // laneID -> clientID
    Finished   []int
    Abandoned  []int
}

type FinalStats struct {
    TotalClients int
    Served       int
    Abandoned    int
    AvgWait      time.Duration
    AvgPlay      time.Duration
}
```

## 6. Channels & Synchronization
- `clientArrivals chan Client`
- `laneAssignments chan Assignment`
- `laneDone chan LaneResult`
- `stateUpdates chan StateSnapshot` (console consumer)
- `webBroadcast chan StateSnapshot` (web hub)
- `statsChan chan FinalStats`

Manager is the sole mutator of shared state, eliminating explicit mutexes. `sync.WaitGroup` tracks lane goroutines for shutdown.

## 7. Control Flow
1. `main` loads config, builds channels, starts goroutines (`WaitGroup` for lanes, scoreboard, hub, HTTP server, stats collector).
2. Client generator emits clients and closes `clientArrivals`.
3. Manager loops with `select` over `clientArrivals`, `laneDone`, `ctx.Done`.
4. Assignments dispatched to lanes; lanes run games concurrently.
5. After each change, manager pushes snapshot to console+web.
6. When all clients finished/abandoned and lanes idle, manager sends `FinalStats`, closes broadcast channels.
7. Scoreboard, hub, HTTP streams observe channel closure and exit.
8. `main` waits for goroutines, prints summary, exits cleanly.

## 8. Configuration
- `LanePoolSize` (default 5).
- Client generation parameters: total clients, arrival interval, play duration range, max-wait range.
- HTTP server port (default `8080`).
- Log verbosity.
- Optional flags via `flag` package or env vars.

## 9. Error Handling & Observability
- Context cancellation (Ctrl+C) propagated to manager to stop intake gracefully.
- Panic-safe goroutines (recover + log).
- Structured logging for events (arrival, assign, completion, abandonment).
- Optional Prometheus metrics (stretch).

## 10. Testing Strategy
- Unit tests for queue logic and timeout handling (manager internal API).
- Deterministic integration test: known client set, assert stats and ordering.
- Web hub test: register mock subscribers, ensure snapshots delivered and channels closed.
- Manual E2E: `go run ./cmd/sim`, visit `http://localhost:8080`, verify UI matches console.

## 11. Stretch Goals
- Replace SSE with WebSocket plus interactive controls (pause/resume).
- Multiple centers sharing same hub over gRPC.
- Persistent storage of sessions.
- UI enhancements (charts, animations).

## 12. Acceptance Criteria
- No goroutines leak after simulation ends (verified via WaitGroup/logs).
- Queue behavior strictly FIFO.
- Never more concurrent games than `LanePoolSize`.
- Clients exceeding `MaxWait` marked abandoned; metrics consistent between console, stats, and UI.
- Web UI updates in near real time (<200 ms) and terminates gracefully when simulation completes.

