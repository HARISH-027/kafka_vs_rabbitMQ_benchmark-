import { useState } from "react";
import { exportUrl } from "@/api/client";
import { Button, Card, Empty, Switch } from "@/components/ui";
import { count, when } from "@/lib/format";
import { useLab } from "@/state/lab";

const FORMATS = [["pdf", "PDF report"], ["xlsx", "Excel"], ["csv", "CSV"], ["json", "JSON"]] as const;
const KINDS = [{ value: "all", label: "All" }, { value: "demo", label: "Demo and lab" }, { value: "formal", label: "Official" }];
const FORMAL = new Set(["low", "medium", "high", "stress", "workers", "payload", "endurance"]);

export function HistoryPage({ show }: { show: (page: string, id: string) => void }) {
  const { runs, replay } = useLab();
  const [kind, setKind] = useState("all");
  const [search, setSearch] = useState("");
  const shown = runs.filter(
    (r) => (kind === "all" || FORMAL.has(r.preset) === (kind === "formal")) &&
      `${r.name} ${r.id}`.toLowerCase().includes(search.toLowerCase()),
  );
  return (
    <div className="space-y-6">
      <h1 className="text-3xl font-semibold">Past runs and reports</h1>
      <div className="flex flex-wrap items-center gap-3">
        <Switch label="Kind" value={kind} options={KINDS} onChange={setKind} />
        <input className="field max-w-64" type="search" placeholder="Search by name or run ID" aria-label="Search runs" value={search} onChange={(e) => setSearch(e.target.value)} />
      </div>
      {shown.length === 0 ? <Empty title="No runs match" /> : (
        <Card className="overflow-x-auto">
          <table className="w-full min-w-[1080px] text-sm">
            <thead className="text-left text-muted"><tr>{["Run", "When", "Orders", "Rate", "Brokers", "State", "Open", "Reports"].map((h) => <th key={h} className="pb-2 font-medium">{h}</th>)}</tr></thead>
            <tbody>
              {shown.map((r) => (
                <tr key={r.id} className="border-t border-line align-top">
                  <td className="py-2.5 pr-4">
                    <button type="button" onClick={() => show("compare", r.id)} className="text-left font-medium underline decoration-line-strong underline-offset-4 hover:decoration-ink">{r.name}</button>
                    <span className="block font-mono text-xs text-muted">{r.id}</span>
                  </td>
                  <td className="py-2.5 pr-4 whitespace-nowrap">{when(r.created_utc)}</td>
                  <td className="py-2.5 pr-4 tabular-nums">{count(r.request.config.events)}</td>
                  <td className="py-2.5 pr-4 tabular-nums">{r.request.config.rate ? `${count(r.request.config.rate)}/s` : "Max"}</td>
                  <td className="py-2.5 pr-4">{r.brokers?.split(",").map((b) => (b === "kafka" ? "Kafka" : "RabbitMQ")).join(", ") ?? "None"}</td>
                  <td className="py-2.5 pr-4 capitalize">{r.status}{r.note && <span className="block max-w-56 text-xs text-muted normal-case">{r.note}</span>}</td>
                  <td className="py-1.5 pr-4"><span className="flex gap-2">
                    <Button onClick={() => { replay(r.id); show("flow", r.id); }}>Replay</Button>
                    <Button onClick={() => show("compare", r.id)}>Compare</Button>
                  </span></td>
                  <td className="py-2.5"><span className="flex gap-3">{FORMATS.map(([kindName, label]) => <a key={kindName} href={exportUrl(r.id, kindName)} download className="underline decoration-line-strong underline-offset-4 hover:decoration-ink">{label}</a>)}</span></td>
                </tr>
              ))}
            </tbody>
          </table>
        </Card>
      )}
    </div>
  );
}
