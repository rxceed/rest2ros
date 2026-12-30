import { Action, ActionClient, Goal, GoalStatus, Ros, Service, Topic, type ITransportFactory } from 'roslib';

export interface RosStatus {
  connected: boolean;
  url: string;
  error: string | null;
}

export interface TopicInfo {
  name: string;
  type: string;
}

interface SubscriptionEntry {
  topic: string;
  type: string;
  onMessage: (msg: unknown) => void;
  handle?: Topic;
}

export interface ActivePublisher {
  topic: string;
  type: string;
  frequency: number;
  duration: number | null;
  startedAt: number;
  endsAt: number | null;
}

interface PublishTimer extends ActivePublisher {
  interval: ReturnType<typeof setInterval>;
  timeout?: ReturnType<typeof setTimeout>;
}

export type ActionMode = 'ros1' | 'ros2';
export type ActionGoalState = 'active' | 'canceling' | 'succeeded' | 'canceled' | 'failed';

export interface ActionGoalInfo {
  id: string;
  action: string;
  type: string;
  mode: ActionMode;
  state: ActionGoalState;
  status: number | null;
  feedback: unknown;
  result: unknown;
  error: string | null;
  startedAt: number;
  finishedAt: number | null;
}

interface TrackedActionGoal {
  info: ActionGoalInfo;
  cancel: () => void;
  cleanup: () => void;
}

export class RosDisconnectedError extends Error {
  constructor(message = 'Not connected to rosbridge') {
    super(message);
    this.name = 'RosDisconnectedError';
  }
}

function formatError(err: unknown): string {
  if (err instanceof Error) return err.message;
  if (err && typeof err === 'object' && 'message' in err && typeof err.message === 'string') {
    return err.message;
  }
  return 'WebSocket connection error';
}

export function validateRosbridgeUrl(raw: string): string {
  const parsed = new URL(raw);
  if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') {
    throw new Error('Rosbridge URL must use ws:// or wss://');
  }
  return raw;
}

export class RosBridge {
  private url: string;
  private lastError: string | null = null;
  private ros!: Ros;
  private publishers = new Map<string, Topic>();
  private publishTimers = new Map<string, PublishTimer>();
  private subscriptions = new Set<SubscriptionEntry>();
  private statusListeners = new Set<(status: RosStatus) => void>();
  private publisherListeners = new Set<(publishers: ActivePublisher[]) => void>();
  private ros1ActionClients = new Map<string, ActionClient>();
  private actionGoals = new Map<string, TrackedActionGoal>();
  private actionListeners = new Set<(goals: ActionGoalInfo[]) => void>();
  private closeListeners = new Set<() => void>();
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private closed = false;
  private readonly transportFactory?: ITransportFactory;

  constructor(
    url = process.env.ROSBRIDGE_URL ?? 'ws://localhost:9090',
    transportFactory?: ITransportFactory,
  ) {
    this.url = validateRosbridgeUrl(url);
    this.transportFactory = transportFactory;
    this.connect(this.url);
  }

  getStatus(): RosStatus {
    return {
      connected: this.ros?.isConnected ?? false,
      url: this.url,
      error: this.lastError,
    };
  }

  onStatusChange(listener: (status: RosStatus) => void): () => void {
    this.statusListeners.add(listener);
    return () => this.statusListeners.delete(listener);
  }

  getActivePublishers(): ActivePublisher[] {
    return Array.from(this.publishTimers.values(), ({ topic, type, frequency, duration, startedAt, endsAt }) => ({
      topic,
      type,
      frequency,
      duration,
      startedAt,
      endsAt,
    }));
  }

  onPublishersChange(listener: (publishers: ActivePublisher[]) => void): () => void {
    this.publisherListeners.add(listener);
    return () => this.publisherListeners.delete(listener);
  }

  connect(nextUrl?: string): RosStatus {
    if (nextUrl !== undefined) {
      this.url = validateRosbridgeUrl(nextUrl);
    }
    this.closed = false;
    this.clearReconnect();
    this.teardownRos();

    const ros = new Ros({ transportFactory: this.transportFactory });
    this.ros = ros;

    ros.on('connection', () => {
      if (this.ros !== ros) return;
      this.lastError = null;
      this.attachSubscriptions(ros);
      this.emitStatus();
    });

    ros.on('close', () => {
      if (this.ros !== ros) return;
      this.stopPublish();
      this.publishers.clear();
      this.clearActiveActions(false);
      this.emitStatus();
      if (!this.closed) this.scheduleReconnect(ros);
    });

    ros.on('error', (err) => {
      if (this.ros !== ros) return;
      this.lastError = formatError(err);
      this.emitStatus();
    });

    ros.connect(this.url).catch((err) => {
      if (this.ros !== ros) return;
      this.lastError = formatError(err);
      this.emitStatus();
      if (!this.closed) this.scheduleReconnect(ros);
    });

    return this.getStatus();
  }

  publish(
    topic: string,
    type: string,
    payload: Record<string, unknown>,
    options?: { frequency?: number; duration?: number },
  ): void {
    this.requireConnected();
    const hadTimer = this.removeTimer(topic);

    const existing = this.publishers.get(topic);
    if (existing && existing.messageType !== type) {
      existing.unadvertise();
      this.publishers.delete(topic);
    }
    let pub = this.publishers.get(topic);
    if (!pub) {
      pub = new Topic({ ros: this.ros, name: topic, messageType: type });
      this.publishers.set(topic, pub);
    }
    pub.publish(payload);

    const frequency = options?.frequency ?? 0;
    const duration = options?.duration ?? 0;
    if (!Number.isFinite(frequency) || frequency <= 0) {
      if (hadTimer) this.emitPublishers();
      return;
    }

    const intervalMs = Math.max(1, 1000 / frequency);
    const validDuration = Number.isFinite(duration) && duration > 0 ? duration : 0;
    const startedAt = Date.now();
    const endsAt = validDuration > 0 ? startedAt + validDuration * 1000 : null;
    const ros = this.ros;

    // ponytail: setInterval has a 1ms floor and minor drift under load; upgrade to an hrtime loop if strict deterministic ROS rate timing is needed.
    const entry: PublishTimer = {
      topic,
      type,
      frequency,
      duration: validDuration > 0 ? validDuration : null,
      startedAt,
      endsAt,
      interval: setInterval(() => {
        if (
          this.ros !== ros ||
          !ros.isConnected ||
          this.publishTimers.get(topic) !== entry ||
          (endsAt !== null && Date.now() >= endsAt)
        ) {
          this.stopPublish(topic);
          return;
        }
        pub.publish(payload);
      }, intervalMs),
    };

    if (validDuration > 0) {
      entry.timeout = setTimeout(() => {
        if (this.publishTimers.get(topic) === entry) {
          this.stopPublish(topic);
        }
      }, validDuration * 1000);
    }

    this.publishTimers.set(topic, entry);
    this.emitPublishers();
  }

  subscribe(topic: string, type: string, onMessage: (msg: unknown) => void): () => void {
    const entry: SubscriptionEntry = { topic, type, onMessage };
    this.subscriptions.add(entry);
    if (this.ros.isConnected) {
      this.attachEntry(this.ros, entry);
    }
    return () => {
      this.subscriptions.delete(entry);
      entry.handle?.unsubscribe(onMessage);
      entry.handle = undefined;
    };
  }

  getTopics(timeoutMs = 5000): Promise<TopicInfo[]> {
    this.requireConnected();
    return this.withTimeout(timeoutMs, (resolve, reject) => {
      this.ros.getTopics(
        (res) => resolve(res.topics.map((name, i) => ({ name, type: res.types[i] ?? '' }))),
        (err) => reject(new Error(err)),
      );
    });
  }

  getServices(timeoutMs = 5000): Promise<string[]> {
    this.requireConnected();
    return this.withTimeout(timeoutMs, (resolve, reject) => {
      this.ros.getServices(resolve, (err) => reject(new Error(err)));
    });
  }

  callService(
    service: string,
    type: string,
    request: Record<string, unknown> = {},
    timeoutSec = 10,
  ): Promise<unknown> {
    this.requireConnected();
    const client = new Service({ ros: this.ros, name: service, serviceType: type });
    return this.withTimeout(timeoutSec * 1000 + 1000, (resolve, reject) => {
      client.callService(
        request,
        resolve,
        (err) => reject(new Error(err)),
        timeoutSec,
      );
    });
  }

  getActionServers(timeoutMs = 5000): Promise<string[]> {
    this.requireConnected();
    return this.withTimeout(timeoutMs, (resolve, reject) => {
      this.ros.getActionServers(resolve, (err) => reject(new Error(err)));
    });
  }

  getActionGoals(): ActionGoalInfo[] {
    return Array.from(this.actionGoals.values(), (g) => ({ ...g.info })).reverse();
  }

  onActionGoalsChange(listener: (goals: ActionGoalInfo[]) => void): () => void {
    this.actionListeners.add(listener);
    return () => this.actionListeners.delete(listener);
  }

  onClose(listener: () => void): () => void {
    this.closeListeners.add(listener);
    return () => this.closeListeners.delete(listener);
  }

  sendActionGoal(
    action: string,
    type: string,
    goal: Record<string, unknown> = {},
    mode: ActionMode = 'ros1',
  ): ActionGoalInfo {
    this.requireConnected();
    const ros = this.ros;

    if (mode === 'ros1') {
      const key = `${action}\0${type}`;
      let client = this.ros1ActionClients.get(key);
      if (!client) {
        client = new ActionClient({ ros, serverName: action, actionName: type });
        this.ros1ActionClients.set(key, client);
      }
      const g = new Goal({ actionClient: client, goalMessage: goal });
      const id = g.goalID;
      const info: ActionGoalInfo = {
        id,
        action,
        type,
        mode: 'ros1',
        state: 'active',
        status: null,
        feedback: null,
        result: null,
        error: null,
        startedAt: Date.now(),
        finishedAt: null,
      };
      const cleanup = () => {
        delete client.goals[id];
        g.removeAllListeners();
        if (Object.keys(client.goals).length === 0 && this.ros1ActionClients.get(key) === client) {
          if (ros.isConnected) client.dispose();
          this.ros1ActionClients.delete(key);
        }
      };

      g.on('status', (st) => {
        if (info.finishedAt !== null) return;
        info.status = st.status;
        this.emitActionGoals();
      });
      g.on('feedback', (fb) => {
        if (info.finishedAt !== null) return;
        info.feedback = fb;
        this.emitActionGoals();
      });
      g.on('result', (res) => {
        if (info.finishedAt !== null) return;
        // ROS 1 actionlib_msgs/GoalStatus: PREEMPTED=2, SUCCEEDED=3, RECALLED=8 (differs from ROS 2 GoalStatus)
        const code = g.status?.status as number | undefined;
        if (code === undefined || code === 3) {
          info.state = 'succeeded';
        } else if (code === 2 || code === 8) {
          info.state = 'canceled';
        } else {
          info.state = 'failed';
          info.error = g.status?.text || `Action failed with status ${code}`;
        }
        info.status = code ?? info.status;
        info.result = res;
        info.finishedAt = Date.now();
        cleanup();
        this.trimFinishedGoals();
        this.emitActionGoals();
      });

      this.actionGoals.set(id, { info, cancel: () => g.cancel(), cleanup });
      g.send();
      this.trimFinishedGoals();
      this.emitActionGoals();
      return { ...info };
    }

    const client = new Action({ ros, name: action, actionType: type });
    const info: ActionGoalInfo = {
      id: '',
      action,
      type,
      mode: 'ros2',
      state: 'active',
      status: null,
      feedback: null,
      result: null,
      error: null,
      startedAt: Date.now(),
      finishedAt: null,
    };
    let goalId = '';
    // roslib's Action.sendGoal uses ros.on(id, ...) without removing listeners on completion.
    const cleanup = () => {
      if (goalId) ros.removeAllListeners(goalId);
    };

    const returnedId = client.sendGoal(
      goal,
      (res) => {
        if (info.finishedAt !== null) return;
        info.state = 'succeeded';
        info.status = GoalStatus.STATUS_SUCCEEDED;
        info.result = res;
        info.finishedAt = Date.now();
        cleanup();
        this.trimFinishedGoals();
        this.emitActionGoals();
      },
      (fb) => {
        if (info.finishedAt !== null) return;
        info.feedback = fb;
        this.emitActionGoals();
      },
      (err) => {
        if (info.finishedAt !== null) return;
        const canceled = err.startsWith('GoalError: Action was canceled');
        info.state = canceled ? 'canceled' : 'failed';
        info.status = canceled
          ? GoalStatus.STATUS_CANCELED
          : err.startsWith('GoalError: Action was aborted')
            ? GoalStatus.STATUS_ABORTED
            : null;
        info.error = err;
        info.finishedAt = Date.now();
        cleanup();
        this.trimFinishedGoals();
        this.emitActionGoals();
      },
    );
    if (!returnedId) {
      throw new Error('Failed to send ROS 2 action goal');
    }
    goalId = returnedId;
    info.id = goalId;
    if (info.finishedAt !== null) {
      cleanup();
    }
    this.actionGoals.set(goalId, { info, cancel: () => client.cancelGoal(goalId), cleanup });
    this.trimFinishedGoals();
    this.emitActionGoals();
    return { ...info };
  }

  cancelActionGoal(id?: string): string[] {
    this.requireConnected();
    if (id !== undefined) {
      const entry = this.actionGoals.get(id);
      if (!entry || entry.info.state !== 'active') return [];
      entry.info.state = 'canceling';
      entry.cancel();
      this.emitActionGoals();
      return [id];
    }
    const canceled: string[] = [];
    for (const [goalId, entry] of this.actionGoals) {
      if (entry.info.state !== 'active') continue;
      entry.info.state = 'canceling';
      entry.cancel();
      canceled.push(goalId);
    }
    if (canceled.length > 0) this.emitActionGoals();
    return canceled;
  }

  stopPublish(topic?: string): string[] {
    if (topic === undefined) {
      const stopped = [...this.publishTimers.keys()];
      for (const name of stopped) this.removeTimer(name);
      if (stopped.length > 0) this.emitPublishers();
      return stopped;
    }
    if (!this.removeTimer(topic)) return [];
    this.emitPublishers();
    return [topic];
  }

  close(): void {
    this.closed = true;
    this.clearReconnect();
    this.teardownRos();
    this.subscriptions.clear();
    for (const listener of [...this.closeListeners]) {
      listener();
    }
    this.closeListeners.clear();
  }

  private requireConnected(): void {
    if (!this.ros?.isConnected) {
      throw new RosDisconnectedError();
    }
  }

  private withTimeout<T>(
    ms: number,
    executor: (resolve: (value: T) => void, reject: (reason: Error) => void) => void,
  ): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('ROS request timed out')), ms);
      executor(
        (val) => {
          clearTimeout(timer);
          resolve(val);
        },
        (err) => {
          clearTimeout(timer);
          reject(err);
        },
      );
    });
  }

  private attachSubscriptions(ros: Ros): void {
    for (const entry of this.subscriptions) {
      this.attachEntry(ros, entry);
    }
  }

  private attachEntry(ros: Ros, entry: SubscriptionEntry): void {
    const t = new Topic({ ros, name: entry.topic, messageType: entry.type });
    entry.handle = t;
    t.subscribe(entry.onMessage);
  }

  private teardownRos(): void {
    this.stopPublish();
    this.clearActiveActions(true);
    for (const entry of this.subscriptions) {
      entry.handle?.unsubscribe(entry.onMessage);
      entry.handle = undefined;
    }
    for (const pub of this.publishers.values()) {
      if (this.ros?.isConnected) pub.unadvertise();
    }
    this.publishers.clear();
    this.ros?.close();
  }

  private clearActiveActions(cancelOnRos: boolean): void {
    let changed = false;
    for (const entry of this.actionGoals.values()) {
      if (entry.info.state === 'active' || entry.info.state === 'canceling') {
        if (cancelOnRos && this.ros?.isConnected) {
          entry.cancel();
        }
        entry.info.state = 'canceled';
        entry.info.error = 'Connection closed';
        entry.info.finishedAt = Date.now();
        entry.cleanup();
        changed = true;
      }
    }
    for (const client of this.ros1ActionClients.values()) {
      if (this.ros?.isConnected) client.dispose();
    }
    this.ros1ActionClients.clear();
    if (changed) this.emitActionGoals();
  }

  // ponytail: keep last 50 action goals in memory; add persistence or pagination if history must survive restarts.
  private trimFinishedGoals(max = 50): void {
    for (const [id, entry] of this.actionGoals) {
      if (this.actionGoals.size <= max) break;
      if (entry.info.finishedAt !== null) {
        this.actionGoals.delete(id);
      }
    }
  }

  private scheduleReconnect(ros: Ros): void {
    this.clearReconnect();
    // ponytail: fixed 3s reconnect interval; add exponential backoff if rosbridge churns.
    this.reconnectTimer = setTimeout(() => {
      if (!this.closed && this.ros === ros && !ros.isConnected) {
        this.connect();
      }
    }, 3000);
  }

  private clearReconnect(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private removeTimer(topic: string): boolean {
    const entry = this.publishTimers.get(topic);
    if (!entry) return false;
    clearInterval(entry.interval);
    if (entry.timeout) clearTimeout(entry.timeout);
    this.publishTimers.delete(topic);
    return true;
  }

  private emitStatus(): void {
    const status = this.getStatus();
    for (const listener of this.statusListeners) {
      listener(status);
    }
  }

  private emitPublishers(): void {
    const publishers = this.getActivePublishers();
    for (const listener of this.publisherListeners) {
      listener(publishers);
    }
  }

  private emitActionGoals(): void {
    const goals = this.getActionGoals();
    for (const listener of this.actionListeners) {
      listener(goals);
    }
  }
}

const globalForBridge = globalThis as typeof globalThis & {
  __rest2rosBridge?: RosBridge;
  __rest2rosShutdownRegistered?: boolean;
};

export function getBridge(): RosBridge {
  if (!globalForBridge.__rest2rosBridge) {
    globalForBridge.__rest2rosBridge = new RosBridge();
  }
  if (!globalForBridge.__rest2rosShutdownRegistered) {
    globalForBridge.__rest2rosShutdownRegistered = true;
    const shutdown = () => globalForBridge.__rest2rosBridge?.close();
    process.once('sveltekit:shutdown' as NodeJS.Signals, shutdown);
    process.once('SIGINT', shutdown);
    process.once('SIGTERM', shutdown);
    process.once('beforeExit', shutdown);
  }
  return globalForBridge.__rest2rosBridge;
}
