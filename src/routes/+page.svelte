<script lang="ts">
  import { onMount } from 'svelte';

  interface RosStatus {
    connected: boolean;
    url: string;
    error: string | null;
  }

  interface TopicInfo {
    name: string;
    type: string;
  }

  interface ActivePublisher {
    topic: string;
    type: string;
    frequency: number;
    duration: number | null;
    startedAt: number;
    endsAt: number | null;
  }

  interface ActionGoalInfo {
    id: string;
    action: string;
    type: string;
    mode: 'ros1' | 'ros2';
    state: 'active' | 'canceling' | 'succeeded' | 'canceled' | 'failed';
    status: number | null;
    feedback: unknown;
    result: unknown;
    error: string | null;
    startedAt: number;
    finishedAt: number | null;
  }

  interface SubscriptionState {
    topic: string;
    type: string;
    count: number;
    lastTs: number | null;
    lastData: string;
    source: EventSource;
  }

  let status = $state<RosStatus>({ connected: false, url: '', error: null });
  let rosUrl = $state('');
  let rosUrlFocused = $state(false);
  let globalError = $state('');

  let topics = $state<TopicInfo[]>([]);
  let topicsError = $state('');
  let topicsLoaded = $state(false);
  let topicFilter = $state('');
  const filteredTopics = $derived(
    topics.filter(
      (t) =>
        t.name.toLowerCase().includes(topicFilter.trim().toLowerCase()) ||
        t.type.toLowerCase().includes(topicFilter.trim().toLowerCase()),
    ),
  );

  let subTopic = $state('');
  let subType = $state('');
  let subscriptions = $state<SubscriptionState[]>([]);

  let pubTopic = $state('');
  let pubType = $state('');
  let pubFreq = $state('');
  let pubDur = $state('');
  let pubPayload = $state('{"data": "hello ros"}');
  let pubStatus = $state('');
  let pubIsError = $state(false);
  let activePublishers = $state<ActivePublisher[]>([]);

  let services = $state<string[]>([]);
  let srvName = $state('');
  let srvType = $state('');
  let srvReq = $state('{}');
  let srvStatus = $state('');
  let srvIsError = $state(false);
  let srvRes = $state<string | null>(null);

  let actionMode = $state<'ros1' | 'ros2'>('ros1');
  let actions = $state<string[]>([]);
  let actName = $state('');
  let actType = $state('');
  let actGoal = $state('{}');
  let actStatus = $state('');
  let actIsError = $state(false);
  let actionGoals = $state<ActionGoalInfo[]>([]);
  const hasActiveGoals = $derived(actionGoals.some((g) => g.state === 'active'));

  async function api<T>(path: string, opts?: RequestInit): Promise<T> {
    const res = await fetch(path, opts);
    const data = (await res.json().catch(() => ({}))) as Record<string, unknown>;
    if (!res.ok) {
      throw new Error(String(data.error || data.message || `HTTP ${res.status}`));
    }
    return data as T;
  }

  function applyStatus(next: RosStatus) {
    status = next;
    if (!rosUrlFocused) rosUrl = next.url || '';
    globalError = next.error ? `rosbridge error: ${next.error}` : '';
  }

  async function loadTopics() {
    try {
      const data = await api<{ topics?: TopicInfo[] }>('/api/topics');
      topics = data.topics || [];
      topicsError = '';
      topicsLoaded = true;
    } catch (err) {
      topicsError = err instanceof Error ? err.message : 'Failed to load topics';
    }
  }

  function subscribe(topic: string, type: string) {
    const name = topic.trim();
    if (!name || subscriptions.some((s) => s.topic === name)) return;
    const params = new URLSearchParams({ topic: name });
    if (type.trim()) params.set('type', type.trim());

    const source = new EventSource(`/api/topics/stream?${params.toString()}`);
    const entry: SubscriptionState = {
      topic: name,
      type: type.trim(),
      count: 0,
      lastTs: null,
      lastData: 'No messages yet',
      source,
    };
    subscriptions = [entry, ...subscriptions];

    source.addEventListener('message', (ev) => {
      const msg = JSON.parse((ev as MessageEvent<string>).data) as {
        data: unknown;
        ts: number;
      };
      const target = subscriptions.find((s) => s.topic === name);
      if (!target) return;
      target.count += 1;
      target.lastTs = msg.ts;
      target.lastData = JSON.stringify(msg.data, null, 2);
    });
  }

  function unsubscribe(topic: string) {
    const target = subscriptions.find((s) => s.topic === topic);
    if (!target) return;
    target.source.close();
    subscriptions = subscriptions.filter((s) => s.topic !== topic);
  }

  async function handleConfigSubmit(e: SubmitEvent) {
    e.preventDefault();
    try {
      applyStatus(
        await api<RosStatus>('/api/config', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ url: rosUrl.trim() }),
        }),
      );
    } catch (err) {
      globalError = err instanceof Error ? err.message : 'Failed to save config';
    }
  }

  async function handleReconnect() {
    try {
      applyStatus(await api<RosStatus>('/api/reconnect', { method: 'POST' }));
    } catch (err) {
      globalError = err instanceof Error ? err.message : 'Failed to reconnect';
    }
  }

  async function handlePublish(e: SubmitEvent) {
    e.preventDefault();
    try {
      const payload = JSON.parse(pubPayload || '{}') as Record<string, unknown>;
      const body: Record<string, unknown> = {
        topic: pubTopic.trim(),
        type: pubType.trim(),
        payload,
      };
      if (pubFreq.trim() !== '') body.frequency = Number(pubFreq.trim());
      if (pubDur.trim() !== '') body.duration = Number(pubDur.trim());

      const res = await api<{ frequency?: number; duration?: number }>('/api/topics/publish', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      pubIsError = false;
      if (res.frequency && res.duration) {
        pubStatus = `Publishing at ${res.frequency} Hz for ${res.duration}s`;
      } else if (res.frequency) {
        pubStatus = `Publishing at ${res.frequency} Hz (until next publish)`;
      } else {
        pubStatus = `Published at ${new Date().toLocaleTimeString()}`;
      }
    } catch (err) {
      pubIsError = true;
      pubStatus = err instanceof Error ? err.message : 'Publish failed';
    }
  }

  async function stopPublish(topic?: string) {
    try {
      const res = await api<{ stopped: string[] }>('/api/topics/publish/stop', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(topic ? { topic } : {}),
      });
      pubIsError = false;
      pubStatus = res.stopped.length
        ? `Stopped ${res.stopped.join(', ')}`
        : 'No active repeating publisher';
    } catch (err) {
      pubIsError = true;
      pubStatus = err instanceof Error ? err.message : 'Stop failed';
    }
  }

  async function loadServices() {
    try {
      const data = await api<{ services?: string[] }>('/api/services');
      services = data.services || [];
      srvIsError = false;
      srvStatus = `Loaded ${services.length} services`;
    } catch (err) {
      srvIsError = true;
      srvStatus = err instanceof Error ? err.message : 'Failed to load services';
    }
  }

  async function handleCallService(e: SubmitEvent) {
    e.preventDefault();
    try {
      const request = JSON.parse(srvReq || '{}') as Record<string, unknown>;
      const data = await api<{ response: unknown }>('/api/services/call', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          service: srvName.trim(),
          type: srvType.trim(),
          request,
        }),
      });
      srvIsError = false;
      srvStatus = `Success at ${new Date().toLocaleTimeString()}`;
      srvRes = JSON.stringify(data.response, null, 2);
    } catch (err) {
      srvIsError = true;
      srvStatus = err instanceof Error ? err.message : 'Service call failed';
      srvRes = null;
    }
  }

  async function loadActions() {
    try {
      const data = await api<{ actions?: string[] }>('/api/actions');
      actions = data.actions || [];
      actIsError = false;
      actStatus = `Loaded ${actions.length} action servers`;
    } catch (err) {
      actIsError = true;
      actStatus = err instanceof Error ? err.message : 'Failed to load action servers';
    }
  }

  async function handleSendGoal(e: SubmitEvent) {
    e.preventDefault();
    try {
      const goal = JSON.parse(actGoal || '{}') as Record<string, unknown>;
      const data = await api<{ goal: ActionGoalInfo }>('/api/actions/goal', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          action: actName.trim(),
          type: actType.trim(),
          goal,
          mode: actionMode,
        }),
      });
      actIsError = false;
      actStatus = `Sent ${data.goal.mode.toUpperCase()} goal ${data.goal.id}`;
    } catch (err) {
      actIsError = true;
      actStatus = err instanceof Error ? err.message : 'Failed to send goal';
    }
  }

  async function cancelAction(id?: string) {
    try {
      await api('/api/actions/cancel', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(id ? { id } : {}),
      });
    } catch (err) {
      actIsError = true;
      actStatus = err instanceof Error ? err.message : 'Failed to cancel goal';
    }
  }

  onMount(() => {
    const events = new EventSource('/api/events');
    events.addEventListener('status', (ev) => {
      const next = JSON.parse((ev as MessageEvent<string>).data) as RosStatus;
      applyStatus(next);
      if (next.connected && !topicsLoaded) void loadTopics();
    });
    events.addEventListener('publishers', (ev) => {
      activePublishers = JSON.parse((ev as MessageEvent<string>).data) as ActivePublisher[];
    });
    events.addEventListener('actions', (ev) => {
      actionGoals = JSON.parse((ev as MessageEvent<string>).data) as ActionGoalInfo[];
    });

    return () => {
      events.close();
      for (const s of subscriptions) s.source.close();
    };
  });
</script>

<header>
  <h1>
    rest2ros
    <span id="conn-badge" class={status.connected ? 'badge ok' : 'badge'}>
      {status.connected ? 'Connected' : 'Disconnected'}
    </span>
  </h1>
  <form id="config-form" class="row" onsubmit={handleConfigSubmit}>
    <input
      id="ros-url"
      type="text"
      placeholder="ws://localhost:9090"
      size="28"
      bind:value={rosUrl}
      onfocus={() => (rosUrlFocused = true)}
      onblur={() => (rosUrlFocused = false)}
      required
    />
    <button type="submit">Save &amp; Connect</button>
    <button type="button" id="reconnect-btn" class="secondary" onclick={handleReconnect}>
      Reconnect
    </button>
  </form>
</header>

<div id="global-err" class="err global-err">{globalError}</div>

<main>
  <section>
    <h2>
      Available Topics
      <button id="refresh-topics" class="secondary" type="button" onclick={loadTopics}>
        Refresh
      </button>
    </h2>
    <input id="topic-filter" type="text" placeholder="Filter topics..." bind:value={topicFilter} />
    <div id="topics-list" class="list">
      {#if topicsError}
        <div class="item err">{topicsError}</div>
      {:else if !topicsLoaded}
        <div class="item muted">Click Refresh to load ROS topics</div>
      {:else if filteredTopics.length === 0}
        <div class="item muted">No matching topics</div>
      {:else}
        {#each filteredTopics as t (t.name)}
          <div class="item">
            <div class="meta">
              <div class="topic-name">{t.name}</div>
              <div class="topic-type">{t.type}</div>
            </div>
            <div class="row">
              <button
                type="button"
                class="secondary"
                onclick={() => {
                  pubTopic = t.name;
                  pubType = t.type;
                }}
              >
                Publish
              </button>
              <button
                type="button"
                class={subscriptions.some((s) => s.topic === t.name) ? 'danger' : ''}
                onclick={() =>
                  subscriptions.some((s) => s.topic === t.name)
                    ? unsubscribe(t.name)
                    : subscribe(t.name, t.type)}
              >
                {subscriptions.some((s) => s.topic === t.name) ? 'Unsubscribe' : 'Subscribe'}
              </button>
            </div>
          </div>
        {/each}
      {/if}
    </div>

    <h2 class="subhead">Monitor / Subscribe</h2>
    <form
      id="sub-form"
      class="row"
      onsubmit={(e) => {
        e.preventDefault();
        subscribe(subTopic, subType);
      }}
    >
      <input id="sub-topic" type="text" placeholder="/chatter" class="grow" bind:value={subTopic} required />
      <input
        id="sub-type"
        type="text"
        placeholder="std_msgs/String (optional)"
        class="grow"
        bind:value={subType}
      />
      <button type="submit">Subscribe</button>
    </form>
    <div id="subs-container" class="stack">
      {#each subscriptions as s (s.topic)}
        <div class="sub-card">
          <div class="row between">
            <span class="topic-name">{s.type ? `${s.topic} (${s.type})` : s.topic}</span>
            <div class="row">
              <span class="muted">
                {s.count > 0 && s.lastTs
                  ? `#${s.count} • ${new Date(s.lastTs).toLocaleTimeString()}`
                  : 'waiting...'}
              </span>
              <button type="button" class="danger" onclick={() => unsubscribe(s.topic)}>
                Unsubscribe
              </button>
            </div>
          </div>
          <pre>{s.lastData}</pre>
        </div>
      {/each}
    </div>
  </section>

  <section>
    <h2>Publish Topic</h2>
    <form id="pub-form" class="stack" onsubmit={handlePublish}>
      <div class="row">
        <input id="pub-topic" type="text" placeholder="/chatter" class="grow" bind:value={pubTopic} required />
        <input id="pub-type" type="text" placeholder="std_msgs/String" class="grow" bind:value={pubType} required />
      </div>
      <div class="row">
        <input
          id="pub-freq"
          type="number"
          min="0"
          step="any"
          placeholder="Frequency Hz (optional)"
          class="grow"
          bind:value={pubFreq}
        />
        <input
          id="pub-dur"
          type="number"
          min="0"
          step="any"
          placeholder="Duration s (optional)"
          class="grow"
          bind:value={pubDur}
        />
      </div>
      <textarea id="pub-payload" bind:value={pubPayload}></textarea>
      <div class="row">
        <button type="submit">Publish</button>
        <button type="button" id="pub-stop" class="danger" onclick={() => stopPublish(pubTopic.trim() || undefined)}>
          Stop
        </button>
        <span id="pub-status" class={pubIsError ? 'err' : pubStatus ? 'ok-text' : 'muted'}>
          {pubStatus}
        </span>
      </div>
    </form>

    <h2 class="section-gap">
      Active Publishers
      <button
        id="stop-all-pubs"
        class="danger"
        type="button"
        disabled={activePublishers.length === 0}
        onclick={() => stopPublish()}
      >
        Stop All
      </button>
    </h2>
    <div id="active-pubs" class="list">
      {#if activePublishers.length === 0}
        <div class="item muted">No active publishers</div>
      {:else}
        {#each activePublishers as p (p.topic)}
          <div class="item">
            <div class="meta">
              <div class="topic-name">{p.topic}</div>
              <div class="topic-type">
                {p.type} • {p.frequency} Hz • {p.duration ? `${p.duration}s` : 'until stopped'}
              </div>
            </div>
            <button type="button" class="danger" onclick={() => stopPublish(p.topic)}>Stop</button>
          </div>
        {/each}
      {/if}
    </div>

    <h2 class="section-gap">
      Call Service
      <button id="refresh-services" class="secondary" type="button" onclick={loadServices}>
        Refresh Services
      </button>
    </h2>
    <form id="srv-form" class="stack" onsubmit={handleCallService}>
      <div class="row">
        <input
          id="srv-name"
          list="services-datalist"
          type="text"
          placeholder="/rosapi/get_time"
          class="grow"
          bind:value={srvName}
          required
        />
        <datalist id="services-datalist">
          {#each services as s (s)}
            <option value={s}></option>
          {/each}
        </datalist>
        <input id="srv-type" type="text" placeholder="rosapi/GetTime" class="grow" bind:value={srvType} required />
      </div>
      <textarea id="srv-req" bind:value={srvReq}></textarea>
      <div class="row">
        <button type="submit">Call Service</button>
        <span id="srv-status" class={srvIsError ? 'err' : srvStatus ? 'ok-text' : 'muted'}>
          {srvStatus}
        </span>
      </div>
      {#if srvRes !== null}
        <pre id="srv-res">{srvRes}</pre>
      {/if}
    </form>
  </section>

  <section>
    <h2>
      Action
      <span class="row">
        <span class="toggle" role="group" aria-label="Action ROS mode">
          <button
            id="act-mode-ros1"
            type="button"
            class={actionMode === 'ros1' ? 'toggle-btn active' : 'toggle-btn'}
            aria-pressed={actionMode === 'ros1'}
            onclick={() => (actionMode = 'ros1')}
          >
            ROS 1
          </button>
          <button
            id="act-mode-ros2"
            type="button"
            class={actionMode === 'ros2' ? 'toggle-btn active' : 'toggle-btn'}
            aria-pressed={actionMode === 'ros2'}
            onclick={() => (actionMode = 'ros2')}
          >
            ROS 2
          </button>
        </span>
        <button id="refresh-actions" class="secondary" type="button" onclick={loadActions}>
          Refresh Actions
        </button>
      </span>
    </h2>
    <form id="act-form" class="stack" onsubmit={handleSendGoal}>
      <div class="row">
        <input
          id="act-name"
          list="actions-datalist"
          type="text"
          placeholder="/fibonacci"
          class="grow"
          bind:value={actName}
          required
        />
        <datalist id="actions-datalist">
          {#each actions as a (a)}
            <option value={a}></option>
          {/each}
        </datalist>
        <input
          id="act-type"
          type="text"
          placeholder={actionMode === 'ros1'
            ? 'actionlib_tutorials/FibonacciAction'
            : 'example_interfaces/action/Fibonacci'}
          class="grow"
          bind:value={actType}
          required
        />
      </div>
      <textarea id="act-goal" bind:value={actGoal}></textarea>
      <div class="row">
        <button type="submit">Send Goal</button>
        <span id="act-status" class={actIsError ? 'err' : actStatus ? 'ok-text' : 'muted'}>
          {actStatus}
        </span>
      </div>
    </form>

    <h2 class="section-gap">
      Action Goals
      <button
        id="cancel-all-acts"
        class="danger"
        type="button"
        disabled={!hasActiveGoals}
        onclick={() => cancelAction()}
      >
        Cancel All
      </button>
    </h2>
    <div id="action-goals" class="list">
      {#if actionGoals.length === 0}
        <div class="item muted">No action goals</div>
      {:else}
        {#each actionGoals as g (g.id)}
          <div class="item col">
            <div class="row between">
              <div class="meta">
                <div class="topic-name">
                  {g.action} ({g.mode === 'ros1' ? 'ROS 1' : 'ROS 2'})
                </div>
                <div class="topic-type">{g.type} • {g.id}</div>
              </div>
              <div class="row">
                <span
                  class={g.state === 'succeeded'
                    ? 'badge ok'
                    : g.state === 'active' || g.state === 'canceling'
                      ? 'badge warn'
                      : 'badge'}
                >
                  {g.state}
                </span>
                {#if g.state === 'active'}
                  <button type="button" class="danger" onclick={() => cancelAction(g.id)}>
                    Cancel
                  </button>
                {/if}
              </div>
            </div>
            {#if g.feedback !== null}
              <pre>feedback: {JSON.stringify(g.feedback)}</pre>
            {/if}
            {#if g.result !== null}
              <pre>result: {JSON.stringify(g.result)}</pre>
            {/if}
            {#if g.error}
              <div class="err">{g.error}</div>
            {/if}
          </div>
        {/each}
      {/if}
    </div>
  </section>
</main>

<style>
  :global(:root) {
    --bg: #0f172a;
    --card: #1e293b;
    --border: #334155;
    --text: #e2e8f0;
    --muted: #94a3b8;
    --accent: #38bdf8;
    --ok: #22c55e;
    --err: #ef4444;
    --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  }
  :global(*) {
    box-sizing: border-box;
  }
  :global(body) {
    margin: 0;
    font-family: system-ui, -apple-system, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.4;
  }
  header {
    display: flex;
    flex-wrap: wrap;
    gap: 12px;
    align-items: center;
    justify-content: space-between;
    padding: 14px 20px;
    border-bottom: 1px solid var(--border);
    background: #0b1220;
  }
  h1 {
    margin: 0;
    font-size: 18px;
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .badge {
    font-size: 12px;
    padding: 3px 9px;
    border-radius: 999px;
    font-weight: 600;
    background: #3f1d1d;
    color: #fca5a5;
  }
  .badge.ok {
    background: #143622;
    color: #86efac;
  }
  .badge.warn {
    background: #422006;
    color: #fde68a;
  }
  .toggle {
    display: inline-flex;
    border: 1px solid var(--border);
    border-radius: 6px;
    overflow: hidden;
  }
  .toggle-btn {
    border: none;
    border-radius: 0;
    background: #0f172a;
    color: var(--muted);
    padding: 4px 10px;
    font-size: 12px;
    font-weight: 600;
  }
  .toggle-btn.active {
    background: #1d4ed8;
    color: var(--text);
  }
  .row {
    display: flex;
    gap: 8px;
    align-items: center;
    flex-wrap: wrap;
  }
  .between {
    justify-content: space-between;
  }
  .stack {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .grow {
    flex: 1;
  }
  .global-err {
    padding: 6px 20px 0;
  }
  .subhead {
    margin-top: 4px;
  }
  .section-gap {
    margin-top: 8px;
  }
  main {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(380px, 1fr));
    gap: 16px;
    padding: 16px 20px;
    max-width: 1440px;
    margin: 0 auto;
  }
  section {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 14px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }
  h2 {
    margin: 0;
    font-size: 15px;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  input,
  textarea,
  button {
    font: inherit;
    font-size: 13px;
    border-radius: 6px;
    border: 1px solid var(--border);
    background: #0f172a;
    color: var(--text);
    padding: 7px 10px;
  }
  textarea {
    font-family: var(--mono);
    width: 100%;
    min-height: 90px;
    resize: vertical;
  }
  button {
    cursor: pointer;
    background: #1d4ed8;
    border-color: #2563eb;
    font-weight: 600;
  }
  button.secondary {
    background: #1e293b;
    border-color: var(--border);
  }
  button.danger {
    background: #7f1d1d;
    border-color: #991b1b;
  }
  button:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }
  .list {
    max-height: 260px;
    overflow: auto;
    border: 1px solid var(--border);
    border-radius: 6px;
  }
  .item {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 8px;
    padding: 8px 10px;
    border-bottom: 1px solid var(--border);
    font-size: 13px;
  }
  .item.col {
    flex-direction: column;
    align-items: stretch;
  }
  .item:last-child {
    border-bottom: none;
  }
  .meta {
    min-width: 0;
  }
  .topic-name {
    font-family: var(--mono);
    font-weight: 600;
    word-break: break-all;
  }
  .topic-type {
    font-family: var(--mono);
    font-size: 11px;
    color: var(--muted);
  }
  pre {
    margin: 0;
    padding: 8px;
    background: #0b1220;
    border: 1px solid var(--border);
    border-radius: 6px;
    font-family: var(--mono);
    font-size: 12px;
    overflow: auto;
    max-height: 180px;
    white-space: pre-wrap;
    word-break: break-word;
  }
  .sub-card {
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 10px;
    background: #0f172a;
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .muted {
    color: var(--muted);
    font-size: 12px;
  }
  .err {
    color: #fca5a5;
    font-size: 12px;
  }
  .ok-text {
    color: #86efac;
    font-size: 12px;
  }
</style>
