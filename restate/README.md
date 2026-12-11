# Restate: benchmark application

The Restate implementation of the workloads in `../WORKLOAD.md`. It was created from the Restate TypeScript template (`npx @restatedev/create-app@latest`) and uses `@restatedev/restate-sdk` 1.19.0 and `@restatedev/restate-sdk-gen` 1.19.0, against Restate server 1.8.2-rc.1. Every workload uses a plain service except A1, which uses a Virtual Object.

| Service / handler | Workload | Input |
|---|---|---|
| `W/seq` | W1a, W1b | number of steps (`3` or `10`) |
| `W/seqTimed` | Timed W1b (S3, S4; `../WORKLOAD.md` §3.5): W1b's steps; the first also returns when it began, the last when it ended, so both times are durable in those steps (a time read outside a step would change when Restate replays the invocation after its result was recorded, and the replay would fail). Returns `{start, end, result}`: those times (Unix ms, the app's clock) and the last step's result | number of steps (`10`, at least 2) |
| `W/seqRemote` | W2a, W2b; calls `Branch/step` once per step, in sequence | number of steps (`3` or `10`) |
| `Branch/step` | W2a, W2b child: one step, returned as the call's result | step index |
| `W/fanout` | W3a | none |
| `W/fanoutRemote` | W4 parent; calls `Branch/run` 8 times | none |
| `Branch/run` | W4 child: 3 steps | branch index |
| `W/fanoutRemoteTimed` | Timed W4 (F1, F2; `../WORKLOAD.md` §3.5): W4 with `Branch/runTimed`; returns `{start, end, result}`: the earliest branch start, the latest branch end (Unix ms, the app's clock) and the 8 results | none |
| `Branch/runTimed` | Timed W4 child: W4's 3 steps; the first also returns when it began, the last when it ended, so both times are durable in those steps. Returns `{start, end, value}` | branch index |
| `W/fanoutCo` | W3b: 8 three-step branches as durable coroutines (`restate-sdk-gen`) | none |
| `Counter/{entity}/init` | A1 preload (not timed) | 10 numbers |
| `Counter/{entity}/add` | A1 | `{ "idx": 0–9, "delta": n }` |
| `Counter/{entity}/get` | A1 post-run check (shared handler) | none |

The load generator calls the Restate ingress and sets the `idempotency-key` header to the request ID.

## Run

```sh
npm ci && npm run build
node dist/app.js                                                    # serves W and Counter on :9080
RESTATE_SERVICES=Branch PORT=9081 METRICS_PORT=9465 node dist/app.js   # W4 branch pods
```

| Variable | Default | Meaning |
|---|---|---|
| `RESTATE_SERVICES` | `W,Counter` | Services this process serves. The W4 branch pods use `Branch` and are registered as a separate deployment |
| `PORT` | `9080` | Restate service endpoint (HTTP/2) |
| `METRICS_PORT` | `9464` | Prometheus `/metrics`, with `bench_step_executions_total` |
| `POD_NAME` | host name | Pod label on metrics |
| `STEP_COUNTER_DIR` | unset: off | F1 (../WORKLOAD.md §11): each process also writes its step count to `<dir>/<hostname>-<pid>-<start ms>` on every step, so the count survives a SIGKILL and a container restart; the harness sums the files |
| `RESTATE_LOGGING` | `WARN` in the image (SDK default `INFO`) | SDK log level. At `INFO`, the SDK writes two lines per invocation |

`src/bench.ts` is shared with `../temporal` and `../dbos` and is identical in all three.
