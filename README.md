# rest2ros

REST API and web dashboard bridging HTTP/SSE clients to ROS 1 and ROS 2 topics, services, and actions via `rosbridge_server` and `roslib`, built with **SvelteKit**, **Bun** (`@sveltejs/adapter-bun`), and **Elysia**.

Elysia is mounted at `/api` following the [official SvelteKit integration](https://elysiajs.com/integrations/sveltekit) (`src/routes/api/[...slugs]/+server.ts` forwarding to `app.handle(request)`).

## Prerequisites

- [Bun](https://bun.com)
- ROS 1 (e.g. Noetic) or ROS 2 with `rosbridge_server` and `rosapi` running (e.g. `roslaunch rosbridge_server rosbridge_websocket.launch` on ROS 1, or `ros2 launch rosbridge_server rosbridge_websocket_launch.xml` on ROS 2)

## Quick Start

```bash
bun install
bun run dev
```

Open `http://localhost:5173` in development, or build and run the standalone Bun server on `http://localhost:3000`:

```bash
bun run build
bun run start
```

### Scripts

- `bun run dev` — run SvelteKit dev server under Bun (`bun --bun vite dev`)
- `bun run build` — build production server with `@sveltejs/adapter-bun` (`bun --bun vite build`)
- `bun run start` — run production build (`bun ./build`)
- `bun run preview` — preview built app (`bun --bun vite preview`)
- `bun test` — run unit tests (`src/lib/server/api.test.ts`)
- `bun run typecheck` — run `svelte-kit sync && svelte-check --tsconfig ./tsconfig.json`

### Environment Variables

- `PORT` — HTTP/WebSocket server port (default: `3000`)
- `ROSBRIDGE_URL` — rosbridge WebSocket URL (`ws://` or `wss://`, default: `ws://localhost:9090`)

## Dashboard (`GET /`)

- **Connection Config**: view status, update `ws://` / `wss://` rosbridge URL, and reconnect.
- **Topics & Monitor**: list/filter available ROS topics and subscribe to live message streams over SSE (`/api/topics/stream`).
- **Publish Topic**: publish one-shot or repeating messages, monitor active repeating publishers, and stop individual topics or all at once.
- **Services**: list ROS services and invoke them with JSON requests.
- **Action**: toggle between **ROS 1** (`actionlib`) and **ROS 2** (native action ops), list action servers, send JSON goals, monitor live feedback/results/state over SSE (`/api/events`), and cancel goals.

## REST API

CORS (`Access-Control-Allow-Origin: *`) and `OPTIONS` preflight are enabled for all routes. Requests requiring rosbridge return `503` when disconnected.

### Status & Configuration

- `GET /api/status` — `{ connected, url, error }`
- `GET /api/config` — `{ url }`
- `POST /api/config` — body `{ "url": "ws://localhost:9090" }`, validates `ws://`/`wss://`, reconnects, returns status (`400` on invalid URL)
- `POST /api/reconnect` — reconnects to the configured rosbridge URL

### Topics

- `GET /api/topics` — returns `{ topics: [{ name, type }] }`
- `POST /api/topics/publish` — publishes to a ROS topic:

```json
{
  "topic": "/chatter",
  "type": "std_msgs/String",
  "payload": { "data": "hello" },
  "frequency": 10,
  "duration": 5
}
```

| `frequency` (Hz) | `duration` (s) | Behavior |
| --- | --- | --- |
| unset or `0` | unset, `0`, or `> 0` | Publish once (fire and forget) |
| `> 0` | unset or `0` | Publish repeatedly at `frequency` Hz until the next publish to that topic or stop |
| `> 0` | `> 0` | Publish repeatedly at `frequency` Hz for `duration` seconds |

Any new publish to a topic replaces an existing repeating publish on that same topic.

- `GET /api/topics/publishers` — lists active repeating publishers: `{ publishers: [{ topic, type, frequency, duration, startedAt, endsAt }] }`
- `POST /api/topics/publish/stop` — stops repeating publishers; pass `{ "topic": "/chatter" }` for one topic, or `{}` / no body to stop all. Returns `{ ok: true, stopped: string[] }`

### Services

- `GET /api/services` — returns `{ services: string[] }`
- `POST /api/services/call` — body `{ "service": string, "type": string, "request"?: {} }`, returns `{ ok: true, service, response }`

### Actions

ROS 1 and ROS 2 actions have incompatible wire protocols in `rosbridge_suite` and `roslib`, so action requests accept an optional `mode` (`"ros1"` default or `"ros2"`):

- `GET /api/actions` — returns `{ actions: string[] }` (via `rosapi/action_servers`)
- `GET /api/actions/goals` — returns `{ goals: [{ id, action, type, mode, state, status, feedback, result, error, startedAt, finishedAt }] }`
- `POST /api/actions/goal` — body `{ "action": string, "type": string, "goal"?: {}, "mode"?: "ros1" | "ros2" }`, returns `{ ok: true, goal }`
- `POST /api/actions/cancel` — body `{ "id"?: string }` (omit or `{}` to cancel all active goals), returns `{ ok: true, canceled: string[] }`

## Real-Time Streaming (SSE)

Because Elysia runs inside SvelteKit's `app.handle(request)` route handler, real-time updates use Server-Sent Events (`text/event-stream`):

- `GET /api/events` — streams dashboard state updates with event types:
  - `event: status` — `{ connected, url, error }`
  - `event: publishers` — active repeating publishers array
  - `event: actions` — tracked action goals array
- `GET /api/topics/stream?topic=/chatter&type=std_msgs/String` (`type` optional) — subscribes to a topic and streams `event: message` with `{ topic, data, ts }`. Unsubscribes automatically when the client disconnects.

## Shutdown Behavior

On `sveltekit:shutdown`, `SIGINT`, `SIGTERM`, or `beforeExit`, the server stops all repeating publishers, cancels and cleans up active action goals, unadvertises cached topic publishers, closes open SSE streams, and closes the rosbridge connection.

## ROS 1 & ROS 2 Compatibility

Because `rest2ros` communicates solely via `roslib` (`v2.1.0`) over the `rosbridge` v2 WebSocket protocol (`Ros`, `Topic`, `Service`, `getTopics`, `getServices`), it is **in principle compatible with both ROS 1 and ROS 2** when paired with a matching `rosbridge_suite` server (ROS 1 `rosbridge_suite` or ROS 2 `rosbridge_suite` `ros2` branch), with the following verified caveats:

- **Message & service type strings:** On ROS 2, `rosbridge_suite`'s `ros_loader` accepts both 3-part (`std_msgs/msg/String`) and 2-part (`std_msgs/String`) type strings, though ROS 2 `rosapi` returns 3-part types (`pkg/msg/Type`).
- **Payload schemas differ across ROS 1 / ROS 2:** Message fields must match the target ROS distribution (for example, `std_msgs/Header.stamp` uses `secs`/`nsecs` in ROS 1 vs `sec`/`nanosec` in ROS 2, and `Header` no longer has `seq` in ROS 2).
- **`rosapi` namespace requirement:** `roslib` queries `rosapi/topics` and `rosapi/services` as relative names; on ROS 2 this resolves to `/rosapi/topics` and `/rosapi/services` as long as `rosbridge_websocket` runs in the root `/` namespace (the default) alongside the `rosapi` node.
- **Actions (breaking difference — mode toggle required):** Unlike topics and services, ROS 1 and ROS 2 actions are incompatible on the wire in `roslib@2.1.0` and `rosbridge_suite`:
  - **ROS 1 (`mode: "ros1"`):** uses `ActionClient` + `Goal` over 5 `actionlib` topics (`<action>/goal`, `cancel`, `status`, `feedback`, `result`) with `${actionName}Goal`/`Feedback`/`Result` types (e.g. `actionlib_tutorials/FibonacciAction`) and `actionlib_msgs/GoalStatus` (`PREEMPTED=2`, `SUCCEEDED=3`, `RECALLED=8`).
  - **ROS 2 (`mode: "ros2"`):** uses `Action` with dedicated `rosbridge` v2 ops (`send_action_goal`, `cancel_action_goal`, `action_feedback`, `action_result`), types like `example_interfaces/action/Fibonacci`, and `action_msgs/GoalStatus` (`SUCCEEDED=4`, `CANCELED=5`, `ABORTED=6`).
- **QoS & verification scope:** `rest2ros` uses `roslib`'s default `Topic` options without custom ROS 2 QoS profiles, which may not match strict non-default ROS 2 QoS policies. Compatibility here is verified by inspecting `roslib` and `rosbridge_suite` source; automated tests run against a mock transport rather than live ROS 1/ROS 2 instances.
