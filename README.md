# Bowling Center Simulation

This project implements the concurrency-heavy bowling center described in `bowling_center_spec.md`. It models clients arriving over time, a manager that allocates a fixed pool of lanes, console logging, and a live web dashboard powered by Server Sent Events (SSE).

## Prerequisites

- Go 1.21+

## Run the simulation

```bash
cd /Users/iddeit/Desktop/Projects/students-go
go run ./cmd/bowling \
  -lanes 5 \
  -clients 40 \
  -arrival 450 \
  -http :8080
```

Flags:

- `-lanes` — number of bowling lanes (default `5`)
- `-clients` — total simulated clients (default `40`)
- `-arrival` — client arrival interval in milliseconds (default `750`)
- `-http` — HTTP address for the dashboard (default `:8080`)

While the program runs:

1. Watch live state in the terminal (console scoreboard).
2. Open `http://localhost:8080` to view the dashboard. The UI auto-updates and shows lanes, queue, and aggregate stats.

Need to demonstrate the exact scenario from the assignment (8 clients, 5 lanes, FIFO queue)? Launch:

```bash
go run ./cmd/bowling -lanes 5 -clients 8 -arrival 500
```

This recreates the narrative from `task.md`, showing how the first five clients fill the lanes while the others wait and then get assigned as lanes free up.

Stop the simulation with `Ctrl+C`. All goroutines shut down gracefully, and final stats are printed to the console.

## Project layout

- `cmd/bowling` — CLI entrypoint and flag parsing.
- `internal/sim` — core simulation logic: client generator, manager, lane workers, scoreboard, stats collector.
- `internal/web` — SSE hub, HTTP server, and embedded static assets.
- `bowling_center_spec.md` — original technical specification.
