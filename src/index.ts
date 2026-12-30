import { Elysia, t } from 'elysia';
import { RosBridge, RosDisconnectedError, validateRosbridgeUrl } from './ros';

const dashboardUrl = new URL('./dashboard.html', import.meta.url);

export function createApp(bridge = new RosBridge()) {
  const wsCleanups = new Map<
    string,
    {
      offStatus: () => void;
      offPublishers: () => void;
      offActions: () => void;
      subs: Map<string, () => void>;
    }
  >();
  const requestStarts = new WeakMap<Request, number>();
  const logRequest = (request: Request, status: number | string, startMs: number) => {
    const { pathname, search } = new URL(request.url);
    console.log(
      `[${new Date().toISOString()}] ${request.method} ${pathname}${search} ${status} ${(performance.now() - startMs).toFixed(1)}ms`,
    );
  };

  return new Elysia()
    .onStop(() => {
      bridge.close();
    })
    // ponytail: wildcard CORS (*); switch to an origin allowlist + Vary: Origin if exposed beyond a trusted LAN or if credentials are needed.
    .onRequest(({ request, set }) => {
      const start = performance.now();
      requestStarts.set(request, start);
      set.headers['access-control-allow-origin'] = '*';
      if (request.method === 'OPTIONS') {
        set.headers['access-control-allow-methods'] = 'GET, POST, PUT, PATCH, DELETE, OPTIONS';
        set.headers['access-control-allow-headers'] =
          request.headers.get('access-control-request-headers') || 'Content-Type, Authorization';
        set.headers['access-control-max-age'] = '86400';
        set.headers['vary'] = 'Access-Control-Request-Headers';
        set.status = 204;
        logRequest(request, 204, start);
        return new Response(null, { status: 204 });
      }
    })
    .onAfterResponse(({ request, set, responseValue }) => {
      const start = requestStarts.get(request) ?? performance.now();
      const status = responseValue instanceof Response ? responseValue.status : (set.status ?? 200);
      logRequest(request, status, start);
    })
    .onError(({ error, set }) => {
      if (error instanceof RosDisconnectedError) {
        set.status = 503;
        return { error: error.message };
      }
    })
    .get('/', () => new Response(Bun.file(dashboardUrl), {
      headers: { 'content-type': 'text/html; charset=utf-8' },
    }))
    .get('/api/status', () => bridge.getStatus())
    .get('/api/config', () => ({ url: bridge.getStatus().url }))
    .post(
      '/api/config',
      ({ body, set }) => {
        try {
          validateRosbridgeUrl(body.url);
        } catch (err) {
          set.status = 400;
          return { error: err instanceof Error ? err.message : 'Invalid rosbridge URL' };
        }
        return bridge.connect(body.url);
      },
      { body: t.Object({ url: t.String({ minLength: 1 }) }) },
    )
    .post('/api/reconnect', () => bridge.connect())
    .get('/api/topics', async ({ set }) => {
      try {
        return { topics: await bridge.getTopics() };
      } catch (err) {
        if (err instanceof RosDisconnectedError) throw err;
        set.status = 502;
        return { error: err instanceof Error ? err.message : 'Failed to fetch topics' };
      }
    })
    .post(
      '/api/topics/publish',
      ({ body }) => {
        bridge.publish(body.topic, body.type, body.payload, {
          frequency: body.frequency,
          duration: body.duration,
        });
        return {
          ok: true,
          topic: body.topic,
          type: body.type,
          ...(body.frequency && body.frequency > 0
            ? {
                frequency: body.frequency,
                ...(body.duration && body.duration > 0 ? { duration: body.duration } : {}),
              }
            : {}),
        };
      },
      {
        body: t.Object({
          topic: t.String({ minLength: 1 }),
          type: t.String({ minLength: 1 }),
          payload: t.Record(t.String(), t.Unknown()),
          frequency: t.Optional(t.Number({ minimum: 0 })),
          duration: t.Optional(t.Number({ minimum: 0 })),
        }),
      },
    )
    .post(
      '/api/topics/publish/stop',
      ({ body }) => {
        const stopped = bridge.stopPublish(body?.topic);
        return { ok: true, stopped };
      },
      {
        body: t.Optional(
          t.Object({
            topic: t.Optional(t.String({ minLength: 1 })),
          }),
        ),
      },
    )
    .get('/api/topics/publishers', () => ({ publishers: bridge.getActivePublishers() }))
    .get('/api/services', async ({ set }) => {
      try {
        return { services: await bridge.getServices() };
      } catch (err) {
        if (err instanceof RosDisconnectedError) throw err;
        set.status = 502;
        return { error: err instanceof Error ? err.message : 'Failed to fetch services' };
      }
    })
    .post(
      '/api/services/call',
      async ({ body, set }) => {
        try {
          const response = await bridge.callService(body.service, body.type, body.request ?? {});
          return { ok: true, service: body.service, response };
        } catch (err) {
          if (err instanceof RosDisconnectedError) throw err;
          set.status = 502;
          return { error: err instanceof Error ? err.message : 'Service call failed' };
        }
      },
      {
        body: t.Object({
          service: t.String({ minLength: 1 }),
          type: t.String({ minLength: 1 }),
          request: t.Optional(t.Record(t.String(), t.Unknown())),
        }),
      },
    )
    .get('/api/actions', async ({ set }) => {
      try {
        return { actions: await bridge.getActionServers() };
      } catch (err) {
        if (err instanceof RosDisconnectedError) throw err;
        set.status = 502;
        return { error: err instanceof Error ? err.message : 'Failed to fetch action servers' };
      }
    })
    .get('/api/actions/goals', () => ({ goals: bridge.getActionGoals() }))
    .post(
      '/api/actions/goal',
      ({ body }) => {
        const goal = bridge.sendActionGoal(
          body.action,
          body.type,
          body.goal ?? {},
          body.mode ?? 'ros1',
        );
        return { ok: true, goal };
      },
      {
        body: t.Object({
          action: t.String({ minLength: 1 }),
          type: t.String({ minLength: 1 }),
          goal: t.Optional(t.Record(t.String(), t.Unknown())),
          mode: t.Optional(t.Union([t.Literal('ros1'), t.Literal('ros2')])),
        }),
      },
    )
    .post(
      '/api/actions/cancel',
      ({ body }) => {
        const canceled = bridge.cancelActionGoal(body?.id);
        return { ok: true, canceled };
      },
      {
        body: t.Optional(
          t.Object({
            id: t.Optional(t.String({ minLength: 1 })),
          }),
        ),
      },
    )
    .ws('/ws', {
      body: t.Union([
        t.Object({
          action: t.Literal('subscribe'),
          topic: t.String({ minLength: 1 }),
          type: t.Optional(t.String()),
        }),
        t.Object({
          action: t.Literal('unsubscribe'),
          topic: t.String({ minLength: 1 }),
        }),
      ]),
      open(ws) {
        const subs = new Map<string, () => void>();
        const offStatus = bridge.onStatusChange((status) => {
          ws.send({ type: 'status', data: status });
        });
        const offPublishers = bridge.onPublishersChange((publishers) => {
          ws.send({ type: 'publishers', data: publishers });
        });
        const offActions = bridge.onActionGoalsChange((goals) => {
          ws.send({ type: 'actions', data: goals });
        });
        wsCleanups.set(ws.id, { offStatus, offPublishers, offActions, subs });
        ws.send({ type: 'status', data: bridge.getStatus() });
        ws.send({ type: 'publishers', data: bridge.getActivePublishers() });
        ws.send({ type: 'actions', data: bridge.getActionGoals() });
      },
      message(ws, msg) {
        const state = wsCleanups.get(ws.id);
        if (!state) return;

        if (msg.action === 'subscribe') {
          state.subs.get(msg.topic)?.();
          const unsub = bridge.subscribe(msg.topic, msg.type ?? '', (data) => {
            ws.send({ type: 'message', topic: msg.topic, data, ts: Date.now() });
          });
          state.subs.set(msg.topic, unsub);
        } else {
          state.subs.get(msg.topic)?.();
          state.subs.delete(msg.topic);
        }
      },
      close(ws) {
        const state = wsCleanups.get(ws.id);
        if (!state) return;
        state.offStatus();
        state.offPublishers();
        state.offActions();
        for (const unsub of state.subs.values()) unsub();
        wsCleanups.delete(ws.id);
      },
    });
}

if (import.meta.main) {
  const port = Number(process.env.PORT ?? 3000);
  const bridge = new RosBridge();
  const app = createApp(bridge).listen(port);
  console.log(`rest2ros listening on http://localhost:${app.server?.port} (rosbridge: ${bridge.getStatus().url})`);

  let shuttingDown = false;
  const shutdown = async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    bridge.close();
    try {
      await app.stop(true);
    } finally {
      process.exit(0);
    }
  };
  process.once('SIGINT', shutdown);
  process.once('SIGTERM', shutdown);
  process.once('beforeExit', () => bridge.close());
}
