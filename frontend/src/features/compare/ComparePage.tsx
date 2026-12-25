import type { ReactNode } from "react";
import { FaceOff } from "@/components/FaceOff";
import { Empty, Notice } from "@/components/ui";
import { useLab } from "@/state/lab";
import { CpuChart, ProcessingCharts, StorageCharts } from "./charts";
import { SweepPanel } from "./SweepPanel";
import { cautions, headline, workload } from "./story";

const RESULTS = [
  "order_p50", "order_p99", "execution_s", "cpu_avg", "cpu_peak",
  "disk_growth", "disk_after_drain", "mem_peak", "success_pct",
];

export function ComparePage() {
  const { experiment, sides, comparison } = useLab();
  if (!experiment) {
    return <Empty title="No runs yet">Open Run and start the quick demo. Results appear here as they are measured.</Empty>;
  }
  const { kafka, rabbitmq } = sides;
  return (
    <div className="space-y-10">
      <section className="space-y-5">
        <div>
          <p className="text-muted">{workload(experiment, kafka.trial ?? rabbitmq.trial)}</p>
          <h1 className="mt-1 max-w-[42ch] text-2xl leading-tight font-semibold sm:text-3xl">
            {headline(kafka.trial, rabbitmq.trial, comparison)}
          </h1>
        </div>
        {experiment.request.mode === "live" && <Notice tone="warn">Both brokers shared the server at the same time in this run. Use it to explain the flow, not to rank them.</Notice>}
        <FaceOff title="Results" keys={RESULTS} />
        <p className="text-sm text-muted">
          Select a row to see how it is calculated. {cautions([kafka.trial, rabbitmq.trial], comparison).join(". ")}
        </p>
      </section>
      <SweepPanel />
      <Section title="Processing time"><ProcessingCharts /></Section>
      <Section title="CPU cores"><div className="lg:col-span-2"><CpuChart /></div></Section>
      <Section title="Storage"><StorageCharts /></Section>
    </div>
  );
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="space-y-3">
      <h2 className="text-xl font-semibold">{title}</h2>
      <div className="grid gap-4 lg:grid-cols-2">{children}</div>
    </section>
  );
}
