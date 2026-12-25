import type { Broker, SampleData } from "@/api/types";
import { bothBrokers, type Series, TimeChart } from "@/components/TimeChart";
import { BrokerMark, Card } from "@/components/ui";
import { BROKER, BROKERS } from "@/lib/broker";
import { count, number } from "@/lib/format";
import { series } from "@/lib/timeline";
import { useLab } from "@/state/lab";

const WORK = ["warmup", "load", "drain"];

function useBoth(read: (data: SampleData) => number | null | undefined, phases?: string[]): Series[] {
  const { sides } = useLab();
  return bothBrokers((b) => series(sides[b].timeline, read, phases));
}

export function ProcessingCharts() {
  const { sides } = useLab();
  const rate = (sides.kafka.trial ?? sides.rabbitmq.trial)?.config.rate;
  return (
    <>
      <LatencySpread />
      <TimeChart title="Orders completed per second" unit="/s"
        limit={rate ? { value: rate, label: `Planned ${count(rate)}/s` } : undefined}
        help="An order counts once all four services have finished it."
        series={useBoth((d) => d.rates?.full_orders, WORK)} />
    </>
  );
}

export function CpuChart() {
  return (
    <TimeChart title="CPU cores in use" unit="cores" limit={{ value: 4, label: "Limit 4 cores" }}
      help="The broker only, not our test programs." series={useBoth((d) => d.broker?.cpu_cores)} />
  );
}

export function StorageCharts() {
  return (
    <>
      <TimeChart title="Disk space used" unit="bytes"
        help="Kafka keeps finished orders until their time limit ends. RabbitMQ removes them once handled."
        series={useBoth((d) => d.disk?.allocated)} />
      <TimeChart title="RAM used" unit="bytes" help="Includes disk data that Linux keeps in memory."
        series={useBoth((d) => d.broker?.memory)} />
    </>
  );
}

const STEPS = [
  { family: "confirm", label: "Accepted by broker" },
  { family: "completion", label: "One service done" },
  { family: "order", label: "All four done" },
];

/** P50 to P99 as one line per broker: short and left is fast and predictable. */
function LatencySpread() {
  const { sides } = useLab();
  const stats = (b: Broker, family: string) => sides[b].trial?.summary?.latency[family];
  const largest = Math.max(
    1, ...BROKERS.flatMap((b) => STEPS.map((s) => stats(b, s.family)?.p99 ?? 0)),
  );
  const place = (v: number) => `${(v / largest) * 100}%`;
  return (
    <Card title="Typical and slow orders"
      help="The left dot is the typical order (P50). The right dot is the slow 1 in 100 (P99). Short lines mean predictable.">
      <div className="space-y-5 pt-1">
        {STEPS.map(({ family, label }) => (
          <div key={family}>
            <p className="mb-1 text-sm font-medium">{label}</p>
            {BROKERS.map((b) => {
              const s = stats(b, family);
              if (s?.p50 == null || s.p99 == null) return null;
              return (
                <div key={b} className="grid grid-cols-[6.5rem_1fr_9rem] items-center gap-3 py-1 text-sm">
                  <BrokerMark broker={b} className="font-medium" />
                  <span className="relative h-3">
                    <span className="absolute top-[5px] h-0.5" style={{ left: place(s.p50), width: place(s.p99 - s.p50), background: BROKER[b].color }} />
                    {[s.p50, s.p99].map((v, i) => (
                      <span key={i === 0 ? "p50" : "p99"} className="absolute size-3 -translate-x-1/2 rounded-full ring-2 ring-white"
                        style={{ left: place(v), background: BROKER[b].color }} />
                    ))}
                  </span>
                  <span className="text-right tabular-nums">{number(s.p50)} to {number(s.p99)} ms</span>
                </div>
              );
            })}
          </div>
        ))}
      </div>
    </Card>
  );
}
