import { Store } from "./store";

/** The shared time cursor. Every chart, flow and storage view reads this one clock. */
export interface Clock {
  t: number;
  start: number;
  end: number;
  playing: boolean;
  speed: number;
  /** Follow the run in progress. */
  live: boolean;
  /** Newest moment of the run in progress, or null when everything shown is a recording. */
  head: number | null;
}

export const clock = new Store<Clock>({ t: 0, start: 0, end: 1, playing: false, speed: 1, live: false, head: null });

/** Following stays this far behind the newest reading, so that motion is smooth. */
const LIVE_LAG_S = 0.7;
const LIVE_SNAP_S = 3;

let frame = 0;
let previous = 0;

function step(now: number): void {
  const state = clock.get();
  const elapsed = Math.min((now - previous) / 1000, 0.25);
  previous = now;
  if (state.live && state.head !== null) {
    clock.update({ t: follow(state.t + elapsed, state.head) });
  } else if (state.playing) {
    const t = Math.min(state.end, state.t + elapsed * state.speed);
    clock.update({ t, playing: t < state.end });
  } else return;
  frame = requestAnimationFrame(step);
}

/** Real-time motion towards the newest reading; jumps only when far away from it. */
export function follow(t: number, head: number): number {
  return Math.abs(head - t) > LIVE_SNAP_S ? head - LIVE_LAG_S : Math.min(t, head);
}

function run(): void {
  cancelAnimationFrame(frame);
  previous = performance.now();
  frame = requestAnimationFrame(step);
}

export function play(): void {
  const state = clock.get();
  clock.update({ playing: true, live: false, t: state.t >= state.end ? state.start : state.t });
  run();
}

export function playFrom(t: number): void {
  seek(t);
  play();
}

export function pause(): void {
  cancelAnimationFrame(frame);
  clock.update({ playing: false, live: false });
}

export function seek(t: number): void {
  const { start, end } = clock.get();
  clock.update({ t: Math.min(end, Math.max(start, t)), live: false });
}

export function goLive(): void {
  clock.update({ playing: false, live: true });
  run();
}

/** Called when telemetry arrives. A run that has just begun is followed automatically. */
export function setRange(start: number, end: number, head: number | null): void {
  const state = clock.get();
  if (state.start === start && state.end === end && state.head === head) return;
  const began = head !== null && state.head === null;
  const ended = head === null && state.head !== null;
  clock.set({
    ...state, start, end, head,
    live: began || (state.live && !ended),
    playing: state.playing && !began,
    t: Math.min(end, Math.max(start, state.t)),
  });
  if (began) run();
}
