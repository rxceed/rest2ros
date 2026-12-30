import { Elysia, t } from 'elysia';
import { RosBridge, RosDisconnectedError, validateRosbridgeUrl } from './ros';

function createSseResponse(
  request: Request,
  setup: (send: (event: string, data: unknown) => void, close: () => void) => () => void,
): Response {
  const encoder = new TextEncoder();
  let closed = false;
  let cleanup = () => {};
  let controller!: ReadableStreamDefaultController<Uint8Array>;

  const close = () => {
    if (closed) return;
    closed = true;
    request.signal.removeEventListener('abort', close);
    cleanup();
    try {
      controller.close();
    } catch {
      // Stream already closed by client/runtime
    }
  };

  const send = (event: string, data: unknown) => {
    if (closed) return;
    try {
      controller.enqueue(encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`));
    } catch {
      close();
    }
  };

  const stream = new ReadableStream<Uint8Array>({
    start(ctrl) {
      controller = ctrl;
      if (request.signal.aborted) {
        close();
        return;
      }
      request.signal.addEventListener('abort', close, { once: true });
      ctrl.enqueue(encoder.encode(': connected\n\n'));
      cleanup = setup(send, close);
    },
    cancel() {
      close();
    },
  });

  return new Response(stream, {
    headers: {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-cache, no-transform',
      connection: 'keep-alive',
    },
  });
}

export function createApi(bridge: RosBridge) {
  const requestStarts = new WeakMap<Request, number>();
  const logRequest = (request: Request, status: number | string, startMs: number) => {
    const { pathname, search } = new URL(request.url);
    console.log(
      `[${new Date().toISOString()}] ${request.method} ${pathname}${search} ${status} ${(performance.now() - startMs).toFixed(1)}ms`,
    );
  };

  return new Elysia({ prefix: '/api' })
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
    .get('/status', () => bridge.getStatus())
    .get('/config', () => ({ url: bridge.getStatus().url }))
    .post(
      '/config',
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
    .post('/reconnect', () => bridge.connect())
    .get('/topics', async ({ set }) => {
      try {
        return { topics: await bridge.getTopics() };
      } catch (err) {
        if (err instanceof RosDisconnectedError) throw err;
        set.status = 502;
        return { error: err instanceof Error ? err.message : 'Failed to fetch topics' };
      }
    })
    .post(
      '/topics/publish',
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
      '/topics/publish/stop',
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
    .get('/topics/publishers', () => ({ publishers: bridge.getActivePublishers() }))
    .get(
      '/topics/stream',
      ({ request, query }) =>
        createSseResponse(request, (send, close) => {
          const unsub = bridge.subscribe(query.topic, query.type ?? '', (data) => {
            send('message', { topic: query.topic, data, ts: Date.now() });
          });
          const offClose = bridge.onClose(close);
          return () => {
            offClose();
            unsub();
          };
        }),
      {
        query: t.Object({
          topic: t.String({ minLength: 1 }),
          type: t.Optional(t.String()),
        }),
      },
    )
    .get('/services', async ({ set }) => {
      try {
        return { services: await bridge.getServices() };
      } catch (err) {
        if (err instanceof RosDisconnectedError) throw err;
        set.status = 502;
        return { error: err instanceof Error ? err.message : 'Failed to fetch services' };
      }
    })
    .post(
      '/services/call',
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
    .get('/actions', async ({ set }) => {
      try {
        return { actions: await bridge.getActionServers() };
      } catch (err) {
        if (err instanceof RosDisconnectedError) throw err;
        set.status = 502;
        return { error: err instanceof Error ? err.message : 'Failed to fetch action servers' };
      }
    })
    .get('/actions/goals', () => ({ goals: bridge.getActionGoals() }))
    .post(
      '/actions/goal',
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
      '/actions/cancel',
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
    .get('/events', ({ request }) =>
      createSseResponse(request, (send, close) => {
        const offStatus = bridge.onStatusChange((status) => send('status', status));
        const offPublishers = bridge.onPublishersChange((publishers) =>
          send('publishers', publishers),
        );
        const offActions = bridge.onActionGoalsChange((goals) => send('actions', goals));
        const offClose = bridge.onClose(close);

        send('status', bridge.getStatus());
        send('publishers', bridge.getActivePublishers());
        send('actions', bridge.getActionGoals());

        return () => {
          offClose();
          offStatus();
          offPublishers();
          offActions();
        };
      }),
    );
}
