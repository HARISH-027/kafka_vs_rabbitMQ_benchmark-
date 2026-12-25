import type { ECharts } from "echarts/core";
import { type ReactNode, useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { Broker } from "@/api/types";
import { BROKER, BROKERS } from "@/lib/broker";
import { clock as formatClock, withUnit } from "@/lib/format";
import type { Point } from "@/lib/timeline";
import { clock, seek } from "@/state/clock";
import { useLab } from "@/state/lab";
import { axis, Chart, type ChartOption, MUTED, tooltip } from "./Chart";
import { Card } from "./ui";

export interface Series {
  name: string;
  color: string;
  points: Point[];
  dashed?: boolean;
  /** Series sharing a stack name are drawn on top of each other. */
  stack?: string;
}

interface Props {
  title: string;
  help?: ReactNode;
  unit: string;
  series: Series[];
  limit?: { value: number; label: string };
  height?: number;
  missing?: string;
}

/** One series per broker from the same reading, on the same axis. */
export function bothBrokers(read: (broker: Broker) => Point[]): Series[] {
  return BROKERS.map((b) => ({ name: BROKER[b].name, color: BROKER[b].color, points: read(b) }));
}

const GRID = { left: 64, right: 16, top: 14, bottom: 26 };

const WHOLE = new Set(["count", "tasks", "orders"]);

export function TimeChart({ title, help, unit, series, limit, height = 210, missing }: Props) {
  const [asTable, setAsTable] = useState(false);
  const { sides } = useLab();
  const plot = useRef<ECharts | null>(null);
  const hasData = series.some((s) => s.points.some((p) => p[1] !== null));

  const marks = useMemo(() => {
    const line = sides.kafka.timeline ?? sides.rabbitmq.timeline;
    const load = line?.phases.find((p) => p.name === "load");
    return { load, faults: line?.faults ?? [] };
  }, [sides.kafka.timeline, sides.rabbitmq.timeline]);

  const option = useMemo<ChartOption>(() => {
    const { load, faults } = marks;
    const step = unit.startsWith("bytes") ? binaryStep(series, limit?.value) : null;
    const background = {
      name: "", type: "line", data: [], silent: true,
      markArea: load && {
        itemStyle: { color: "#14181f", opacity: 0.035 },
        data: [[{ xAxis: load.start }, { xAxis: load.end }]],
      },
      markLine: {
        symbol: "none",
        label: { color: MUTED, fontSize: 11, formatter: "{b}", position: "insideEndTop" },
        lineStyle: { color: MUTED, width: 1.5, type: [6, 4] },
        data: [
          ...(limit ? [{ name: limit.label, yAxis: limit.value }] : []),
          ...faults.map((f) => ({ name: f.action.replace("_", " "), xAxis: f.t })),
        ],
      },
    };
    return {
      grid: GRID,
      tooltip: {
        ...tooltip, trigger: "axis",
        formatter: (raw: unknown) => describe(raw, unit),
      },
      xAxis: {
        type: "value", min: clock.get().start, max: clock.get().end, ...axis,
        splitLine: { show: false },
        axisLabel: { ...axis.axisLabel, formatter: (v: number) => formatClock(v).replace(/\.\d$/, ""), showMinLabel: false, showMaxLabel: false },
      },
      yAxis: {
        type: "value", min: 0, splitNumber: 3, minInterval: WHOLE.has(unit) ? 1 : undefined, ...(step && { interval: step }), ...axis, axisLine: { show: false },
        axisLabel: { ...axis.axisLabel, showMaxLabel: !limit || step !== null, formatter: (v: number) => withUnit(v, unit) },
        max: (v: { max: number }) => {
          const top = Math.max(v.max, limit?.value ?? 0);
          if (step) return Math.ceil((top * 1.02) / step) * step;
          return limit ? top * 1.04 : null;
        },
      },
      series: [
        ...series.map((s) => ({
          name: s.name, type: "line", data: s.points, showSymbol: false, color: s.color,
          stack: s.stack, connectNulls: false, sampling: "minmax",
          lineStyle: { width: s.stack ? 0 : 2, type: s.dashed ? [5, 4] : "solid" },
          areaStyle: s.stack ? { opacity: 0.85 } : undefined,
        })),
        background,
      ],
    };
  }, [series, unit, limit, marks]);

  const ready = useCallback((chart: ECharts) => {
    plot.current = chart;
    chart.getZr().on("click", (event) => {
      const [t] = chart.convertFromPixel("grid", [event.offsetX, event.offsetY]) as number[];
      if (t !== undefined) seek(t);
    });
  }, []);

  return (
    <Card
      title={title}
      help={help}
      aside={
        <button
          type="button" onClick={() => setAsTable(!asTable)} aria-pressed={asTable}
          className="shrink-0 text-sm text-muted underline-offset-4 hover:underline"
        >
          {asTable ? "Chart" : "Table"}
        </button>
      }
    >
      <Legend series={series} />
      {!hasData ? (
        <p className="grid place-items-center text-sm text-muted" style={{ height }}>
          {missing ?? "No readings yet"}
        </p>
      ) : asTable ? (
        <PointTable series={series} unit={unit} height={height} />
      ) : (
        <div className="relative">
          <Chart option={option} height={height} group="time" onReady={ready}
            label={`${title}. ${series.map((s) => s.name).join(" and ")} over time.`} />
          <Cursor plot={plot} />
        </div>
      )}
    </Card>
  );
}

/** Gridlines at round KiB, MiB or GiB values; decimal steps would read as 190.7 MiB. */
function binaryStep(series: Series[], limit = 0): number {
  const stacked = series.some((s) => s.stack);
  const peaks = series.map((s) => s.points.reduce((top, p) => Math.max(top, p[1] ?? 0), 0));
  const top = Math.max(limit, stacked ? peaks.reduce((a, b) => a + b, 0) : Math.max(...peaks), 1);
  return 2 ** Math.ceil(Math.log2(top / 4));
}

function describe(raw: unknown, unit: string): string {
  const rows = (raw as { seriesName: string; marker: string; value: Point }[]).filter((r) => r.seriesName);
  if (!rows[0]) return "";
  const lines = rows.map((r) => `${r.marker}${r.seriesName}&ensp;<b>${withUnit(r.value[1], unit)}</b>`);
  return [`<span style="color:${MUTED}">${formatClock(rows[0].value[0])}</span>`, ...lines].join("<br>");
}

function Legend({ series }: { series: Series[] }) {
  return (
    <ul className="mb-1 flex flex-wrap gap-x-4 gap-y-1 text-sm text-muted">
      {series.map((s) => (
        <li key={s.name} className="flex items-center gap-1.5">
          <span
            aria-hidden className="h-0 w-4 border-t-2"
            style={{ borderColor: s.color, borderStyle: s.dashed ? "dashed" : "solid", borderTopWidth: s.stack ? 8 : 2 }}
          />
          {s.name}
        </li>
      ))}
    </ul>
  );
}

/** The shared time cursor, moved directly so that playback never redraws the chart. */
function Cursor({ plot }: { plot: { current: ECharts | null } }) {
  const bar = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const move = () => {
      const chart = plot.current;
      if (!bar.current || !chart || chart.isDisposed()) return;
      const x = Number(chart.convertToPixel({ xAxisIndex: 0 }, clock.get().t));
      bar.current.style.transform = `translateX(${x}px)`;
      bar.current.style.opacity = Number.isFinite(x) ? "1" : "0";
    };
    const timer = window.setTimeout(move, 60);
    const stop = clock.subscribe(move);
    return () => {
      window.clearTimeout(timer);
      stop();
    };
  }, [plot]);
  return (
    <div ref={bar} aria-hidden className="pointer-events-none absolute left-0 w-px bg-ink"
      style={{ top: GRID.top, bottom: GRID.bottom }} />
  );
}

function PointTable({ series, unit, height }: { series: Series[]; unit: string; height: number }) {
  return (
    <div className="grid gap-4 overflow-auto sm:grid-cols-2" style={{ height }}>
      {series.map((s) => (
        <table key={s.name} className="h-fit w-full text-sm tabular-nums">
          <thead className="sticky top-0 bg-white text-left">
            <tr><th className="font-medium">Time</th><th className="text-right font-medium">{s.name}</th></tr>
          </thead>
          <tbody>
            {s.points.map(([t, v]) => (
              <tr key={t} className="border-t border-line">
                <td className="text-muted">{formatClock(t)}</td>
                <td className="text-right">{withUnit(v, unit)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      ))}
    </div>
  );
}
