import { useEffect, useMemo, useState, useSyncExternalStore } from "react";
import { api, openStream } from "@/api/client";
import type { TelemetryEvent } from "@/api/types";
import { buildTimeline, type Timeline } from "@/lib/timeline";

const RECONNECT_MS = 1500;
const PUBLISH_MS = 250;

export type Link = "loading" | "live" | "reconnecting" | "stored" | "error";

interface Snapshot {
  timeline: Timeline | null;
  link: Link;
  receivedAt: number;
}

/**
 * All telemetry of one trial. Finished runs load once; running ones follow a WebSocket and
 * resume from the last sequence number after a dropped connection, so no sample is lost.
 */
class TrialFeed {
  private events: TelemetryEvent[] = [];
  private listeners = new Set<() => void>();
  private snapshot: Snapshot = { timeline: null, link: "loading", receivedAt: 0 };
  private publishTimer: number | undefined;

  constructor(private readonly trial: string) {
    void this.load();
  }

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  get = () => this.snapshot;

  private async load() {
    try {
      this.append(await api.telemetry(this.trial));
    } catch {
      this.publish("error");
      window.setTimeout(() => void this.load(), RECONNECT_MS);
      return;
    }
    if (this.isFinished()) this.publish("stored");
    else this.connect();
  }

  private connect() {
    const socket = openStream(this.trial, this.lastSeq());
    socket.onopen = () => this.publish("live");
    socket.onmessage = (message) => {
      this.append(JSON.parse(message.data as string) as TelemetryEvent[]);
      // Rebuilding is bounded to four times a second however fast events arrive.
      this.publishTimer ??= window.setTimeout(() => {
        this.publishTimer = undefined;
        this.publish(this.isFinished() ? "stored" : "live");
      }, PUBLISH_MS);
    };
    socket.onclose = () => {
      if (this.isFinished()) return;
      this.publish("reconnecting");
      window.setTimeout(() => this.connect(), RECONNECT_MS);
    };
  }

  private lastSeq() {
    return this.events[this.events.length - 1]?.seq ?? -1;
  }

  private isFinished() {
    return this.events[this.events.length - 1]?.kind === "finished";
  }

  private append(batch: TelemetryEvent[]) {
    const last = this.lastSeq();
    for (const event of batch) if (event.seq > last) this.events.push(event);
  }

  private publish(link: Link) {
    this.snapshot = { timeline: buildTimeline(this.events), link, receivedAt: Date.now() };
    for (const listener of this.listeners) listener();
  }
}

const feeds = new Map<string, TrialFeed>();
const NOTHING: Snapshot = { timeline: null, link: "loading", receivedAt: 0 };

function feedFor(trial: string): TrialFeed {
  let feed = feeds.get(trial);
  if (!feed) {
    feed = new TrialFeed(trial);
    feeds.set(trial, feed);
  }
  return feed;
}

export function useTrial(trial: string | undefined): Snapshot {
  const feed = useMemo(() => (trial ? feedFor(trial) : null), [trial]);
  return useSyncExternalStore(feed?.subscribe ?? (() => () => {}), feed?.get ?? (() => NOTHING));
}

/** Seconds since the last telemetry arrived, refreshed once a second. */
export function useAge(receivedAt: number): number {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, []);
  return Math.max(0, Math.round((now - receivedAt) / 1000));
}
