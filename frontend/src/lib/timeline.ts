import type { Broker, SampleData, TelemetryEvent, TraceItem } from "@/api/types";

/** One trial's telemetry on a run-relative clock, in seconds. Orders start at t = 0. */
export interface Timeline {
  trial: string;
  broker: Broker;
  samples: Sample[];
  phases: { name: string; start: number; end: number }[];
  faults: { t: number; action: string; services: number[]; origin: string }[];
  traces: OrderTrace[];
  notes: { t: number; text: string }[];
  replay: { old_orders: number; sentinels: number } | null;
  start: number;
  end: number;
  finished: boolean;
}

export interface Sample {
  t: number;
  phase: string;
  data: SampleData;
  missing: Record<string, string>;
}

export interface OrderTrace {
  seq: number;
  sent: number;
  confirmed: number;
  services: Partial<Record<string, { received: number; at: number; stage: TraceItem["stage"]; partition: number }>>;
}

const EMPTY_PHASES = new Set(["reconcile"]);

export function buildTimeline(events: TelemetryEvent[]): Timeline | null {
  const first = events[0];
  if (!first) return null;
  const started = events.find((e) => e.kind === "load_started");
  // Until orders start, count from the first event so that the clock still moves.
  const origin = started ? (started.data as { t0_ns: number }).t0_ns : first.mono_ns;
  const at = (ns: number) => (ns - origin) / 1e9;
  const last = events[events.length - 1] as TelemetryEvent;

  const timeline: Timeline = {
    trial: first.trial, broker: first.broker, samples: [], phases: [], faults: [], traces: [],
    notes: [], replay: null, start: at(first.mono_ns), end: at(last.mono_ns),
    finished: last.kind === "finished",
  };
  const traces = new Map<number, OrderTrace>();
  for (const event of events) addEvent(timeline, traces, event, at);
  // A service can report an order before its confirmation arrives; show it once both are known.
  timeline.traces = [...traces.values()]
    .filter((trace) => Number.isFinite(trace.sent))
    .sort((a, b) => a.sent - b.sent);
  return timeline;
}

function addEvent(
  line: Timeline,
  traces: Map<number, OrderTrace>,
  event: TelemetryEvent,
  at: (ns: number) => number,
): void {
  const t = at(event.mono_ns);
  switch (event.kind) {
    case "sample":
      line.samples.push({
        t, phase: event.phase, data: event.data as SampleData, missing: event.missing,
      });
      break;
    case "phase": {
      const { name } = event.data as { name: string };
      const open = line.phases[line.phases.length - 1];
      if (open) open.end = t;
      if (!EMPTY_PHASES.has(name)) line.phases.push({ name, start: t, end: line.end });
      break;
    }
    case "fault":
      line.faults.push({ t, ...(event.data as { action: string; services: number[]; origin: string }) });
      break;
    case "note":
      line.notes.push({ t, text: (event.data as { text: string }).text });
      break;
    case "replay":
      line.replay = event.data as Timeline["replay"];
      break;
    case "trace":
      for (const item of (event.data as { items: TraceItem[] }).items) addTrace(traces, item, at);
  }
}

function addTrace(
  traces: Map<number, OrderTrace>,
  item: TraceItem,
  at: (ns: number) => number,
): void {
  let trace = traces.get(item.seq);
  if (!trace) {
    trace = { seq: item.seq, sent: Number.NaN, confirmed: Number.NaN, services: {} };
    traces.set(item.seq, trace);
  }
  if (item.stage === "confirmed") {
    trace.sent = at(item.sent ?? item.at);
    trace.confirmed = at(item.at);
  } else if (item.service) {
    trace.services[item.service] = {
      received: at(item.received ?? item.at), at: at(item.at), stage: item.stage,
      partition: item.partition ?? -1,
    };
  }
}

/** Latest sample at or before `t`: what was actually known at that moment. */
export function sampleAt(line: Timeline | null | undefined, t: number): Sample | null {
  if (!line) return null;
  let low = 0;
  let high = line.samples.length - 1;
  let found: Sample | null = null;
  while (low <= high) {
    const middle = (low + high) >> 1;
    const sample = line.samples[middle] as Sample;
    if (sample.t <= t) {
      found = sample;
      low = middle + 1;
    } else high = middle - 1;
  }
  return found;
}

export type Point = [number, number | null];

/** A chart series: one value per sample, with gaps kept as gaps. */
export function series(
  line: Timeline | null | undefined,
  read: (data: SampleData) => number | null | undefined,
  phases?: string[],
): Point[] {
  if (!line) return [];
  return line.samples
    .filter((s) => !phases || phases.includes(s.phase))
    .map((s) => {
      const value = read(s.data) ?? null;
      // Older recordings hold one negative rate, where the count restarted after warm-up.
      return [s.t, value !== null && value < 0 ? null : value];
    });
}
