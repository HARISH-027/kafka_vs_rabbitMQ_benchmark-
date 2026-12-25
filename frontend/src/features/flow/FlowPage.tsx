import { useState } from "react";
import { BrokerMark, Card, Empty } from "@/components/ui";
import { BROKERS, STATE } from "@/lib/broker";
import { count } from "@/lib/format";
import { sampleAt } from "@/lib/timeline";
import { clock } from "@/state/clock";
import { useLab } from "@/state/lab";
import { useStore } from "@/state/store";
import { FlowMap } from "./FlowMap";
import { OrderInspector } from "./OrderInspector";

const DOES = {
  kafka: "Kafka writes each order once to a shared log. Every service keeps its own bookmark and reads at its own pace.",
  rabbitmq: "RabbitMQ gives each service its own queue. An order leaves the queue once that service confirms it is done.",
};

export function FlowPage() {
  const { experiment, sides } = useLab();
  const config = (sides.kafka.trial ?? sides.rabbitmq.trial)?.config;
  const [chosen, setChosen] = useState<number | null>(null);
  if (!experiment || !config) return <Empty title="Nothing to follow yet">Start a run, then watch its orders move here.</Empty>;
  const warmup = config.rate ? Math.floor(config.rate * config.warmup_s) : 0;

  return (
    <div className="space-y-6">
      <header>
        <h1 className="text-3xl font-semibold">Watch the orders move</h1>
        <p className="mt-1 max-w-[75ch] text-muted">
          Press play below. Dots are a sample of real orders, shown when they were really sent. They travel slower than in reality so you can see them; the counts are exact.
        </p>
      </header>
      <div className="grid gap-4 2xl:grid-cols-2">
        {BROKERS.map((b) => (
          <Card key={b} title={<BrokerMark broker={b} />} help={DOES[b]} aside={<Waiting broker={b} />}>
            {sides[b].trial ? <FlowMap broker={b} pick={(seq) => setChosen(Math.max(1, seq - warmup + 1))} /> : <Empty title="Not run yet" />}
          </Card>
        ))}
      </div>
      <ul className="flex flex-wrap gap-x-6 gap-y-1 text-sm text-muted">
        {([["Published", STATE.published], ["Delivered to a service", STATE.processing], ["Done", STATE.done], ["Failed", STATE.failed]] as const).map(([text, s]) => (
          <li key={text} className="flex items-center gap-1.5"><span aria-hidden className="size-2.5 rounded-full" style={{ background: s.color }} />{text}</li>
        ))}
        <li>Click a dot to follow that order.</li>
      </ul>
      <OrderInspector position={chosen ?? config.pinned_order} choose={setChosen} />
    </div>
  );
}

function Waiting({ broker }: { broker: "kafka" | "rabbitmq" }) {
  const { sides } = useLab();
  const { t } = useStore(clock);
  const counts = sampleAt(sides[broker].timeline, t)?.data.counts;
  return (
    <p className="shrink-0 text-right text-sm text-muted">
      <span className="block text-2xl leading-tight font-semibold text-ink">{count(counts?.full_orders ?? 0)}</span>orders complete
    </p>
  );
}
