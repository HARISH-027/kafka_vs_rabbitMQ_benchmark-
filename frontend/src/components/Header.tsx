import { useAge } from "@/state/telemetry";
import { BROKER, BROKERS } from "@/lib/broker";
import { phaseLabel } from "@/lib/format";
import { useLab } from "@/state/lab";
import { StopButton } from "./StopButton";

export const PAGES = [
  ["compare", "Compare"], ["flow", "Live flow"], ["storage", "Storage"], ["run", "Run"],
  ["faults", "Fault lab"], ["history", "History"],
] as const;

export function Header({ page, go }: { page: string; go: (page: string) => void }) {
  const present = () => (document.fullscreenElement ? document.exitFullscreen() : document.documentElement.requestFullscreen());
  return (
    <header className="sticky top-0 z-30 border-b border-line bg-white">
      <div className="mx-auto flex h-14 max-w-[1500px] items-center gap-6 px-4 sm:px-6">
        <span className="hidden items-center gap-1.5 font-semibold lg:flex">
          <span aria-hidden className="size-3 rounded-[2px] bg-kafka" /><span aria-hidden className="-ml-2.5 size-3 rounded-full bg-rabbit mix-blend-multiply" />
          BrokerBench
        </span>
        <nav aria-label="Pages" className="h-full min-w-0 flex-1 overflow-x-auto">
          <ul className="flex h-full gap-5">
            {PAGES.map(([key, label]) => (
              <li key={key}>
                <button type="button" aria-current={page === key ? "page" : undefined} onClick={() => go(key)}
                  className="h-full border-b-2 border-transparent text-sm font-medium whitespace-nowrap text-muted hover:text-ink aria-[current=page]:border-ink aria-[current=page]:text-ink">{label}</button>
              </li>
            ))}
          </ul>
        </nav>
        <button type="button" onClick={() => void present()} aria-label="Full screen" title="Full screen" className="hidden size-9 place-items-center rounded-md hover:bg-page md:grid">
          <svg viewBox="0 0 16 16" className="size-4 fill-none stroke-ink stroke-[1.5]" aria-hidden><path d="M2 6V2h4M10 2h4v4M14 10v4h-4M6 14H2v-4" /></svg>
        </button>
      </div>
      <StatusLine />
    </header>
  );
}

/** Always answers: which run is this, is it live, and how fresh are the numbers? */
function StatusLine() {
  const { experiment, sides, variant, repetition, choose, state } = useLab();
  const newest = Math.max(sides.kafka.receivedAt, sides.rabbitmq.receivedAt);
  const age = useAge(newest);
  if (!experiment) return null;
  const running = state.experiment === experiment.id;
  const links = BROKERS.map((b) => sides[b].link);
  const broken = links.includes("reconnecting") || links.includes("error");
  const pairs = [...new Map(experiment.trials.map((x) => [`${x.variant}|${x.repetition}`, x])).values()];
  const active = BROKERS.filter((b) => state.trials[b]).map((b) => {
    const phases = sides[b].timeline?.phases;
    return `${BROKER[b].name}: ${phaseLabel(phases?.at(-1)?.name ?? "starting").toLowerCase()}`;
  });
  return (
    <div className="border-t border-line bg-page">
      <div className="mx-auto flex max-w-[1500px] flex-wrap items-center gap-x-5 gap-y-1 px-4 py-1.5 text-[13px] text-muted sm:px-6">
        <span className="font-medium text-ink">{experiment.name}</span>
        {pairs.length > 1 && (
          <select aria-label="Run shown" className="rounded border border-line-strong bg-white px-1.5 py-0.5" value={`${variant}|${repetition}`}
            onChange={(e) => { const [v, r] = e.target.value.split("|"); choose(v ?? "base", Number(r)); }}>
            {pairs.map((p) => <option key={`${p.variant}|${p.repetition}`} value={`${p.variant}|${p.repetition}`}>{p.variant === "base" ? "" : `${p.variant}, `}pair {p.repetition + 1}</option>)}
          </select>
        )}
        <span className="flex items-center gap-1.5">
          <span aria-hidden className={`size-2 rounded-full ${broken ? "bg-bad" : running ? "bg-good" : "bg-line-strong"}`} />
          {broken ? "Connection lost, retrying" : running ? `Running. ${active.join(", ")}` : `Recorded run, ${experiment.status}`}
        </span>
        {running && newest > 0 && <span>Last reading {age} s ago</span>}
        {running && <StopButton className="ml-auto" />}
        <span className={`hidden font-mono text-xs xl:inline ${running ? "" : "ml-auto"}`}>{experiment.id}</span>
      </div>
    </div>
  );
}
