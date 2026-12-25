import type { ServiceName } from "@/api/types";
import { SERVICES, STATE } from "@/lib/broker";
import type { OrderTrace } from "@/lib/timeline";

/**
 * Real orders take a few milliseconds, too fast to see. Each traced order therefore appears at
 * the moment it was really sent, then travels at a fixed, readable pace. The page says so.
 */
export const TRAVEL_S = 0.9;
export const HANDLE_S = 0.7;
const TOTAL_S = TRAVEL_S * 2 + HANDLE_S;
const MAX_TOKENS = 160;
/** Closer together than this, dots would merge into a line. */
const MIN_GAP_S = 0.16;

export interface Token {
  id: string;
  seq: number;
  leg: "publish" | "deliver" | "handle";
  service: ServiceName | null;
  progress: number;
  color: string;
}

/** Orders visible at time `t`. A paused service holds its copy at the queue until resumed. */
export function tokensAt(traces: OrderTrace[], t: number): Token[] {
  const tokens: Token[] = [];
  for (let i = lastSentBefore(traces, t); i >= 0 && tokens.length < MAX_TOKENS; i--) {
    const trace = traces[i] as OrderTrace;
    if (!isSpaced(traces, i)) continue;
    const age = t - trace.sent;
    if (age <= TRAVEL_S) {
      tokens.push({ id: `${trace.seq}`, seq: trace.seq, leg: "publish", service: null, progress: age / TRAVEL_S, color: STATE.published.color });
      continue;
    }
    for (const service of SERVICES) addServiceToken(tokens, trace, service, t);
    if (age > 60) break; // older orders can only matter during a pause, and those are capped
  }
  return tokens;
}

/** Keeps the first order in each time slot, so the same orders are shown at every moment. */
function isSpaced(traces: OrderTrace[], i: number): boolean {
  const slot = (trace: OrderTrace | undefined) => Math.floor((trace?.sent ?? -1e9) / MIN_GAP_S);
  return slot(traces[i]) !== slot(traces[i - 1]);
}

function addServiceToken(tokens: Token[], trace: OrderTrace, service: ServiceName, t: number): void {
  const visit = trace.services[service];
  if (!visit) return;
  const leaves = Math.max(visit.received, trace.sent + TRAVEL_S);
  const age = t - leaves;
  if (age < 0 || age > TOTAL_S - TRAVEL_S) return;
  const base = { id: `${trace.seq}-${service}`, seq: trace.seq, service };
  if (age <= TRAVEL_S) {
    tokens.push({ ...base, leg: "deliver", progress: age / TRAVEL_S, color: STATE.processing.color });
  } else {
    const color = visit.stage === "success" || visit.stage === "duplicate" ? STATE.done.color : STATE.failed.color;
    tokens.push({ ...base, leg: "handle", progress: (age - TRAVEL_S) / HANDLE_S, color });
  }
}

function lastSentBefore(traces: OrderTrace[], t: number): number {
  let low = 0;
  let high = traces.length;
  while (low < high) {
    const middle = (low + high) >> 1;
    if ((traces[middle] as OrderTrace).sent <= t) low = middle + 1;
    else high = middle;
  }
  return low - 1;
}
