import type { Comparison, Experiment, Trial } from "@/api/types";
import { BROKER } from "@/lib/broker";
import { count, withUnit } from "@/lib/format";

const metric = (trial: Trial | undefined, key: string) => trial?.summary?.metrics[key]?.value ?? null;

/** What was asked of both brokers, in one sentence. */
export function workload(experiment: Experiment, trial: Trial | undefined): string {
  const cfg = trial?.config ?? experiment.request.config;
  const pace = cfg.rate ? `at ${count(cfg.rate)} per second` : "as fast as possible";
  return `${count(cfg.events)} orders of ${withUnit(cfg.payload_bytes, "bytes")} ${pace}, each handled by four services.`;
}

/**
 * The headline. It states measurements, and never calls a winner on thin evidence. With repeated
 * runs it quotes the median time, as the table does, and the least complete run.
 */
export function headline(
  kafka: Trial | undefined, rabbit: Trial | undefined, comparison: Comparison | null,
): string {
  const finished = [kafka, rabbit].filter((t) => t?.summary);
  if (finished.length === 0) return "Waiting for the first result";
  if (finished.length === 1) {
    const trial = finished[0] as Trial;
    return `${BROKER[trial.broker].name} completed ${count(metric(trial, "full_orders"))} orders, 99 in 100 within ${withUnit(metric(trial, "order_p99"), "ms")}`;
  }
  const across = (key: string) => {
    const row = comparison?.rows.find((r) => r.key === key);
    return [row?.kafka, row?.rabbitmq];
  };
  const chosen = [kafka, rabbit];
  const done = across("full_order_pct").map((all, i) => {
    const runs = (all?.runs ?? []).filter((v) => v !== null);
    return runs.length ? Math.min(...runs) : metric(chosen[i], "full_order_pct");
  });
  const p99 = across("order_p99").map((all, i) =>
    withUnit(all?.median ?? metric(chosen[i], "order_p99"), "ms"));
  const complete = done.every((d) => d === 100) ? "Both completed every order" : `Kafka completed ${withUnit(done[0], "%")} of orders, RabbitMQ ${withUnit(done[1], "%")}`;
  if (kafka?.config.faults.length) return `${complete}, despite a failure caused on purpose.`;
  return `${complete}. 99 in 100 finished within ${p99[0]} on Kafka and ${p99[1]} on RabbitMQ.`;
}

export function cautions(trials: (Trial | undefined)[], comparison: Comparison | null): string[] {
  const flags = trials.flatMap((t) =>
    (t?.summary?.flags ?? []).map((f) => `${BROKER[(t as Trial).broker].name}: ${f.text}`),
  );
  return comparison ? [comparison.note.replace(/\.$/, ""), ...flags] : flags;
}

