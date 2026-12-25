import type { Broker, Stage } from "@/api/types";
import { bothBrokers, TimeChart } from "@/components/TimeChart";
import { BrokerMark, Card, Empty, Meter } from "@/components/ui";
import { BROKER, BROKERS } from "@/lib/broker";
import { bytes, clock as formatClock, count } from "@/lib/format";
import { sampleAt, series } from "@/lib/timeline";
import { clock, seek } from "@/state/clock";
import { useLab } from "@/state/lab";
import { useStore } from "@/state/store";

export function StoragePage() {
  const { experiment, sides } = useLab();
  if (!experiment) return <Empty title="No recording yet">Run "Where the data lives" to see how each broker keeps orders.</Empty>;
  return (
    <div className="space-y-6">
      <header>
        <h1 className="text-3xl font-semibold">RAM and disk used</h1>
        <p className="mt-1 max-w-[75ch] text-muted">
          Drag the timeline below. The bars show the reading taken at that moment.
        </p>
      </header>
      <div className="grid gap-4 xl:grid-cols-2">{BROKERS.map((b) => <Usage key={b} broker={b} />)}</div>
      <Stages />
      <div className="grid gap-4 lg:grid-cols-2">
        <TimeChart title="RAM" unit="bytes" series={bothBrokers((b) => series(sides[b].timeline, (d) => d.broker?.memory))} />
        <TimeChart title="Disk space" unit="bytes" series={bothBrokers((b) => series(sides[b].timeline, (d) => d.disk?.allocated))} />
      </div>
      <Replay />
    </div>
  );
}

/** The RAM and disk one broker uses at the time cursor. */
function Usage({ broker }: { broker: Broker }) {
  const { sides } = useLab();
  const { t } = useStore(clock);
  const { timeline, trial } = sides[broker];
  if (!trial) return <Card title={<BrokerMark broker={broker} />}><Empty title="Not run yet" /></Card>;
  const data = sampleAt(timeline, t)?.data;
  const start = timeline?.samples.find((s) => s.data.disk)?.data.disk?.allocated ?? 0;
  const { color, steps } = BROKER[broker];
  const ram = data?.broker;
  const growth = data?.disk ? Math.max(0, data.disk.allocated - start) : null;
  const biggest = Math.max(1, ...BROKERS.flatMap((b) => (sides[b].timeline?.samples ?? []).map((s) => s.data.disk?.allocated ?? 0)));

  return (
    <Card title={<BrokerMark broker={broker} />}>
      <div className="space-y-4">
        <div>
          <Meter label="RAM, of the 4 GiB allowed" value={ram?.memory ?? null} limit={ram?.memory_limit ?? null} text={bytes(ram?.memory)} color={color} />
          <p className="mt-1.5 flex flex-wrap gap-x-4 text-xs text-muted tabular-nums">
            {([["Program", ram?.anon], ["File cache", ram?.file], ["Kernel", ram?.kernel]] as const).map(([name, v], i) => (
              <span key={name} className="flex items-center gap-1.5"><span aria-hidden className="size-2 rounded-[2px]" style={{ background: steps[i] }} />{name} {bytes(v)}</span>
            ))}
          </p>
        </div>
        <Meter label="Disk added since the start" value={growth} limit={biggest} text={bytes(growth)} color={color} />
      </div>
    </Card>
  );
}

/** Recorded snapshots. Choosing one moves the shared time cursor there. */
function Stages() {
  const { sides } = useLab();
  const both = BROKERS.map((b) => ({ b, stages: sides[b].trial?.summary?.stages ?? [], line: sides[b].timeline }));
  const names = both.flatMap((x) => x.stages.map((s) => s.stage)).filter((n, i, all) => all.indexOf(n) === i);
  if (names.length === 0) return null;
  const find = (stages: Stage[], name: string) => stages.find((s) => s.stage === name);
  const jump = (name: string) => {
    for (const { stages, line } of both) {
      const stage = find(stages, name);
      const loadAt = both.find((x) => x.line === line);
      const origin = sides[loadAt?.b ?? "kafka"].trial?.summary?.phases.find((p) => p.name === "starting");
      if (stage && line && origin) return seek(line.start + (stage.mono_ns - origin.start_ns) / 1e9);
    }
  };
  return (
    <Card title="Five moments that tell the story" help="Choose one to move every view to that point. All values were measured, not modelled.">
      <div className="overflow-x-auto">
        <table className="w-full min-w-[720px] text-sm tabular-nums">
          <thead className="text-left text-muted">
            <tr><th className="py-1.5 font-medium">Moment</th>
              {BROKERS.flatMap((b) => ["Waiting", "Kept", "RAM", "Disk"].map((h) => <th key={b + h} className="pl-3 text-right font-medium"><span className="block text-xs">{BROKER[b].name}</span>{h}</th>))}</tr>
          </thead>
          <tbody>
            {names.map((name) => (
              <tr key={name} className="border-t border-line">
                <td className="py-1"><button type="button" onClick={() => jump(name)} className="py-1.5 text-left font-medium underline decoration-line-strong underline-offset-4 hover:decoration-ink">{name}</button></td>
                {both.flatMap(({ b, stages }) => {
                  const s = find(stages, name);
                  return [count(s?.pending), count(s?.retained), bytes(s?.memory), bytes(s?.disk)].map((v, i) => <td key={b + String(i)} className="pl-3 text-right">{v}</td>);
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {BROKERS.flatMap((b) => (sides[b].timeline?.notes ?? []).map((n) => <p key={b + n.t} className="mt-2 text-sm text-muted">{BROKER[b].name} at {formatClock(n.t)}: {n.text}.</p>))}
    </Card>
  );
}

function Replay() {
  const { sides } = useLab();
  const results = BROKERS.map((b) => ({ b, replay: sides[b].timeline?.replay })).filter((r) => r.replay);
  if (results.length === 0) return null;
  return (
    <Card title="A new service joins after everything is finished" help="Can it still read the old orders? One new order was sent to prove that the newcomer was connected.">
      <div className="grid gap-6 sm:grid-cols-2">
        {results.map(({ b, replay }) => (
          <div key={b}><BrokerMark broker={b} />
            <p className="mt-1 text-2xl font-semibold">{count(replay?.old_orders)} old orders received</p>
            <p className="text-sm text-muted">New order received: {replay?.sentinels ? "yes" : "no"}</p></div>
        ))}
      </div>
    </Card>
  );
}
