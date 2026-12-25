import { expect, test } from "vitest";
import type { TelemetryEvent } from "@/api/types";
import { bytes, count, duration, NONE, withUnit } from "./format";
import { buildTimeline, sampleAt, series } from "./timeline";
import { headline } from "@/features/compare/story";
import { TRAVEL_S, tokensAt } from "@/features/flow/tokens";

const SECOND = 1e9;
const event = (kind: string, seconds: number, data: unknown): TelemetryEvent =>
  ({ kind, trial: "x-00-k", broker: "kafka", phase: "load", mono_ns: seconds * SECOND, data, missing: {} }) as unknown as TelemetryEvent;

const EVENTS = [
  event("phase", 8, { name: "warmup" }),
  event("load_started", 10, { t0_ns: 10 * SECOND }),
  event("phase", 10, { name: "load" }),
  event("sample", 11, { counts: { pending: 3 } }),
  event("sample", 12, { counts: null }),
  event("trace", 12, { items: [
    { seq: 9, stage: "success", service: "payment", received: 11.2 * SECOND, at: 11.3 * SECOND },
    { seq: 7, stage: "success", service: "payment", received: 11.01 * SECOND, at: 11.02 * SECOND },
    { seq: 7, stage: "confirmed", sent: 11 * SECOND, at: 11.005 * SECOND },
  ] }),
];

test("time zero is the moment orders start", () => {
  const line = buildTimeline(EVENTS);
  expect(line?.start).toBe(-2);
  expect(line?.phases.map((p) => [p.name, p.start])).toEqual([["warmup", -2], ["load", 0]]);
});

test("the cursor shows only what was known at that moment", () => {
  const line = buildTimeline(EVENTS);
  expect(sampleAt(line, 0.9)).toBeNull();
  expect(sampleAt(line, 1.5)?.data.counts?.pending).toBe(3);
});

test("a missing reading stays a gap, never zero", () => {
  expect(series(buildTimeline(EVENTS), (d) => d.counts?.pending)).toEqual([[1, 3], [2, null]]);
});

test("a negative rate, left by a restarted count, is a gap", () => {
  const line = buildTimeline([...EVENTS, event("sample", 13, { rates: { full_orders: -500 } })]);
  expect(series(line, (d) => d.rates?.full_orders).at(-1)).toEqual([3, null]);
});

test("an order without its send time is not drawn", () => {
  expect(buildTimeline(EVENTS)?.traces.map((t) => t.seq)).toEqual([7]);
});

test("a dot is published first, then delivered to the service", () => {
  const traces = buildTimeline(EVENTS)?.traces ?? [];
  expect(tokensAt(traces, 1.1).map((t) => t.leg)).toEqual(["publish"]);
  expect(tokensAt(traces, 1 + TRAVEL_S + 0.1).map((t) => [t.leg, t.service])).toEqual([["deliver", "payment"]]);
});

test("numbers read well and unknown values say so", () => {
  expect(count(1234567)).toBe("1,234,567");
  expect(bytes(1024 ** 3)).toBe("1.00 GiB");
  expect(withUnit(null, "ms")).toBe(NONE);
  expect(duration(64 * 60)).toBe("64 min");
});

test("the headline quotes the median of all runs and the least complete one", () => {
  const trial = (broker: string) => ({ broker, config: { faults: [] }, summary: { metrics: { order_p99: { value: 99 }, full_order_pct: { value: 100 } } } }) as never;
  const row = (key: string, kafka: number[], rabbitmq: number[]) =>
    ({ key, kafka: { median: kafka[1], runs: kafka }, rabbitmq: { median: rabbitmq[1], runs: rabbitmq } });
  const all = (done: number[]) =>
    ({ rows: [row("order_p99", [11, 12, 13], [19, 20, 21]), row("full_order_pct", done, [100, 100, 100])] }) as never;
  expect(headline(trial("kafka"), trial("rabbitmq"), all([100, 100, 100])))
    .toBe("Both completed every order. 99 in 100 finished within 12 ms on Kafka and 20 ms on RabbitMQ.");
  expect(headline(trial("kafka"), trial("rabbitmq"), all([90, 100, 100]))).toContain("Kafka completed 90");
});
