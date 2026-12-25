import { useState } from "react";
import { api } from "@/api/client";
import type { Broker, FaultAction } from "@/api/types";
import { bothBrokers, TimeChart } from "@/components/TimeChart";
import { BrokerMark, Button, Card, Notice, Switch } from "@/components/ui";
import { BROKER, BROKERS, SERVICES } from "@/lib/broker";
import { clock as formatClock } from "@/lib/format";
import { series } from "@/lib/timeline";
import { useLab } from "@/state/lab";

interface Tool {
  action: FaultAction;
  label: string;
  effect: string;
  value?: number;
  confirm?: string;
}

const TOOLS: Tool[] = [
  { action: "pause", label: "Pause the service", effect: "Orders pile up for it. The other services carry on." },
  { action: "resume", label: "Resume the service", effect: "It catches up on everything it missed." },
  { action: "crash", label: "Crash a worker", effect: "Dies after doing the work but before confirming it. The repeat must be caught." },
  { action: "delay", label: "Slow it by 50 ms", effect: "Each order takes 50 ms longer.", value: 50 },
  { action: "delay", label: "Back to full speed", effect: "Removes the extra delay.", value: 0 },
  { action: "failure", label: "Fail 1 in 5 attempts", effect: "Failed attempts are retried, then given up on.", value: 0.2 },
  { action: "failure", label: "Stop failures", effect: "Attempts succeed again.", value: 0 },
  { action: "restart_broker", label: "Restart the broker", effect: "Accepted orders must survive.", confirm: "Restart this lab broker now? Orders in progress will wait until it is back." },
];

export function FaultPage() {
  const { state, sides } = useLab();
  const [service, setService] = useState(3);
  const [message, setMessage] = useState<string | null>(null);
  const active = BROKERS.filter((b) => state.trials[b]);

  const use = async (broker: Broker, tool: Tool) => {
    const trial = state.trials[broker];
    if (!trial || (tool.confirm && !window.confirm(tool.confirm))) return;
    try {
      await api.act(trial, tool.action, [service], tool.value);
      setMessage(null);
    } catch (e) {
      setMessage((e as Error).message);
    }
  };

  return (
    <div className="space-y-6">
      <header>
        <h1 className="text-3xl font-semibold">Break something on purpose</h1>
        <p className="mt-1 max-w-[75ch] text-muted">
          These controls act on the run in progress. For a fair comparison use the presets on the Run page, which break both brokers at exactly the same moment.
        </p>
      </header>
      {active.length === 0 && <Notice>Nothing is running. Start "Pause and catch up" or a longer custom run, then come back here while orders are flowing.</Notice>}
      {message && <Notice tone="bad">{message}</Notice>}
      <Switch label="Service" value={service} onChange={setService} options={SERVICES.map((s, i) => ({ value: i, label: s[0]?.toUpperCase() + s.slice(1) }))} />
      {active.map((b) => (
        <Card key={b} title={<BrokerMark broker={b} />}>
          <div className="grid gap-x-6 gap-y-4 sm:grid-cols-2 xl:grid-cols-4">
            {TOOLS.map((tool) => (
              <div key={tool.label}>
                <Button className="w-full" look={tool.confirm ? "danger" : "plain"} onClick={() => void use(b, tool)}>{tool.label}</Button>
                <p className="mt-1.5 text-xs text-muted">{tool.effect}</p>
              </div>
            ))}
          </div>
        </Card>
      ))}
      <div className="grid gap-4 lg:grid-cols-2">
        <TimeChart title="Work waiting" unit="tasks" series={bothBrokers((b) => series(sides[b].timeline, (d) => d.counts?.pending))} />
        <TimeChart title="Repeats caught" unit="count" help="Deliveries seen a second time and safely ignored, running total."
          series={bothBrokers((b) => series(sides[b].timeline, (d) => d.counts?.duplicates))} />
      </div>
      <FaultLog />
    </div>
  );
}

function FaultLog() {
  const { sides } = useLab();
  const rows = BROKERS.flatMap((b) => (sides[b].timeline?.faults ?? []).map((f) => ({ b, ...f })));
  if (rows.length === 0) return null;
  return (
    <Card title="What was done, and when">
      <ul className="divide-y divide-line text-sm">
        {rows.map((f) => (
          <li key={`${f.b}${f.t}`} className="grid grid-cols-[4.5rem_7rem_1fr_auto] gap-3 py-2 tabular-nums">
            <span>{formatClock(f.t)}</span><span>{BROKER[f.b].name}</span>
            <span className="capitalize">{f.action.replace("_", " ")}{f.action !== "restart_broker" && `: ${f.services.length === 4 ? "all services" : f.services.map((s) => SERVICES[s]).join(", ")}`}</span>
            <span className="text-muted">{f.origin === "manual" ? "By hand" : "Planned"}</span>
          </li>
        ))}
      </ul>
    </Card>
  );
}
