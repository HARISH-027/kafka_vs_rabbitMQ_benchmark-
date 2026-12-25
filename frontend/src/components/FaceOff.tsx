import { useState } from "react";
import type { Broker, BrokerStats, ComparisonRow, MetricDef } from "@/api/types";
import { BROKER } from "@/lib/broker";
import { NONE, withUnit } from "@/lib/format";
import { useLab } from "@/state/lab";
import { BrokerMark } from "./ui";

const BETTER = { high: "Higher is better", low: "Lower is better", context: "For context" };

/**
 * The signature comparison: both brokers share one scale and grow outward from a common centre
 * line, so the longer bar is always the larger number. Open a row for its exact meaning.
 */
export function FaceOff({ keys, title }: { keys: string[]; title?: string }) {
  const { comparison, metric } = useLab();
  const [open, setOpen] = useState<string | null>(null);
  if (!comparison) return null;
  const rows = new Map(comparison.rows.map((r) => [r.key, r]));
  const shown = keys
    .map((key) => ({ def: metric(key), row: rows.get(key) }))
    .filter((r): r is { def: MetricDef; row: ComparisonRow } => r.row !== undefined)
    // A row that neither broker could measure says nothing.
    .filter(({ row }) => row.kafka.median !== null || row.rabbitmq.median !== null);
  if (shown.length === 0) return null;

  return (
    <section className="rounded-lg border border-line bg-white" aria-label={title ?? "Comparison"}>
      <header className="grid grid-cols-[1fr_auto_1fr] items-center gap-3 border-b border-line px-3 py-3 sm:grid-cols-[1fr_minmax(9rem,15rem)_1fr] sm:px-5">
        <BrokerMark broker="kafka" className="justify-self-end" />
        <h3 className="text-center text-sm font-medium text-muted">{title}</h3>
        <BrokerMark broker="rabbitmq" />
      </header>
      {shown.map(({ def, row }) => (
        <Row key={def.key} def={def} row={row} pairs={comparison.pairs}
          open={open === def.key} toggle={() => setOpen(open === def.key ? null : def.key)} />
      ))}
    </section>
  );
}

function Row({ def, row, pairs, open, toggle }: {
  def: MetricDef;
  row: ComparisonRow;
  pairs: number;
  open: boolean;
  toggle: () => void;
}) {
  const largest = Math.max(Math.abs(row.kafka.median ?? 0), Math.abs(row.rabbitmq.median ?? 0));
  return (
    <div className="border-b border-line last:border-0">
      <button type="button" onClick={toggle} aria-expanded={open}
        className="grid w-full grid-cols-2 items-center gap-x-2 gap-y-1 px-3 py-2.5 hover:bg-page sm:grid-cols-[1fr_minmax(9rem,15rem)_1fr] sm:gap-3 sm:px-5">
        <Half side="kafka" stats={row.kafka} unit={def.unit} largest={largest} winner={row.verdict === "kafka"} />
        <span className="order-first col-span-2 text-center text-sm sm:order-none sm:col-span-1">{def.label}</span>
        <Half side="rabbitmq" stats={row.rabbitmq} unit={def.unit} largest={largest} winner={row.verdict === "rabbitmq"} />
      </button>
      {open && <Detail def={def} row={row} pairs={pairs} />}
    </div>
  );
}

function Half({ side, stats, unit, largest, winner }: {
  side: Broker;
  stats: BrokerStats;
  unit: string;
  largest: number;
  winner: boolean;
}) {
  const share = stats.median !== null && largest ? Math.abs(stats.median) / largest : 0;
  const left = side === "kafka";
  return (
    <span className={`flex items-center gap-3 ${left ? "flex-row-reverse" : ""}`}>
      <span className={`flex h-3.5 min-w-0 flex-1 ${left ? "justify-end" : ""}`}>
        <span
          className={left ? "rounded-l-[4px]" : "rounded-r-[4px]"}
          style={{ width: `${share * 100}%`, minWidth: share ? 2 : 0, background: BROKER[side].color }}
        />
      </span>
      <span className={`w-20 shrink-0 text-[13px] sm:w-28 sm:text-[15px] font-semibold ${left ? "text-right" : "text-left"} ${stats.median === null ? "text-muted" : ""}`}>
        {withUnit(stats.median, unit)}
        {winner && <span className="block text-xs font-medium text-good">Better</span>}
      </span>
    </span>
  );
}

function Detail({ def, row, pairs }: { def: MetricDef; row: ComparisonRow; pairs: number }) {
  const { sides } = useLab();
  const reason = (["kafka", "rabbitmq"] as Broker[])
    .map((b) => ({ b, text: sides[b].trial?.summary?.metrics[def.key]?.reason }))
    .filter((r) => r.text);
  const runs = (stats: BrokerStats) => stats.runs.map((v) => withUnit(v, def.unit)).join(", ") || NONE;
  const spread = (s: BrokerStats) => (s.n < 2 ? NONE : `${withUnit(s.q1, def.unit)} to ${withUnit(s.q3, def.unit)}`);
  return (
    <div className="grid gap-x-8 gap-y-3 bg-page px-5 py-4 text-sm md:grid-cols-2">
      <div>
        <p className="font-medium">{def.explain}</p>
        <p className="mt-1 text-muted">{BETTER[def.better]}. Calculated as: {def.formula}. Source: {def.source}.</p>
        {reason.map((r) => <p key={r.b} className="mt-1 text-muted">{BROKER[r.b].name}: {NONE}, {r.text}.</p>)}
      </div>
      <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 tabular-nums">
        <dt className="text-muted">Kafka runs</dt><dd>{runs(row.kafka)}</dd>
        <dt className="text-muted">RabbitMQ runs</dt><dd>{runs(row.rabbitmq)}</dd>
        <dt className="text-muted">Middle half</dt><dd>{spread(row.kafka)} | {spread(row.rabbitmq)}</dd>
        <dt className="text-muted">Finding</dt>
        <dd>
          {row.verdict === "context" ? "Not a score" : row.verdict === "inconclusive"
            ? `Inconclusive (${pairs} pair${pairs === 1 ? "" : "s"})`
            : `${BROKER[row.verdict].name} better in every pair`}
        </dd>
      </dl>
    </div>
  );
}
