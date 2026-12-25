import { useMemo, useState } from "react";
import { axis, Chart, tooltip } from "@/components/Chart";
import { BrokerMark, Card, Switch } from "@/components/ui";
import { BROKER, BROKERS } from "@/lib/broker";
import { withUnit } from "@/lib/format";
import { useLab } from "@/state/lab";

const CHOICES = ["order_p99", "cpu_avg", "disk_growth", "mem_peak"];

/**
 * All runs of a multi-run experiment. Sweeps plot against the varied setting, repetitions as
 * separate dots, so that variation between runs is visible instead of averaged away.
 */
export function SweepPanel() {
  const { experiment, metric } = useLab();
  const [key, setKey] = useState(CHOICES[0] as string);
  const def = metric(key);
  const field = experiment?.request.sweep_field;
  const finished = useMemo(() => experiment?.trials.filter((t) => t.summary) ?? [], [experiment]);

  const option = useMemo(() => {
    const points = (broker: string) =>
      finished
        .filter((t) => t.broker === broker)
        .map((t) => [
          field ? Number(t.variant.split("=")[1]) : t.repetition + 1,
          t.summary?.metrics[key]?.value ?? null,
        ])
        .sort((a, b) => (a[0] as number) - (b[0] as number));
    return {
      grid: { left: 70, right: 24, top: 14, bottom: 42 },
      tooltip: { ...tooltip, trigger: "axis", valueFormatter: (v: unknown) => withUnit(v as number, def.unit) },
      xAxis: {
        type: field === "payload_bytes" ? "log" : "value", minInterval: 1, ...axis, splitLine: { show: false },
        name: field ? field.replaceAll("_", " ") : "Repetition", nameLocation: "middle", nameGap: 28, nameTextStyle: axis.axisLabel,
      },
      yAxis: { type: "value", min: 0, ...axis, axisLabel: { ...axis.axisLabel, formatter: (v: number) => withUnit(v, def.unit) } },
      series: BROKERS.map((b) => ({
        name: BROKER[b].name, type: field ? "line" : "scatter", data: points(b), color: BROKER[b].color,
        symbol: b === "kafka" ? "rect" : "circle", symbolSize: 10, lineStyle: { width: 2 },
      })),
    };
  }, [finished, field, key, def.unit]);

  if (finished.length < 3) return null;
  return (
    <Card title={field ? `As ${field.replaceAll("_", " ")} changes` : "Every run, side by side"}
      help={field ? "Each point is one complete run." : "Dots close together mean the result is repeatable."}
      aside={<div className="flex gap-4 text-sm">{BROKERS.map((b) => <BrokerMark key={b} broker={b} />)}</div>}>
      <div className="mb-3 max-w-full overflow-x-auto">
        <Switch label="Measure" value={key} onChange={setKey} options={CHOICES.map((k) => ({ value: k, label: metric(k).label }))} />
      </div>
      <Chart option={option} height={280} label={`${def.label} for every run`} />
    </Card>
  );
}
