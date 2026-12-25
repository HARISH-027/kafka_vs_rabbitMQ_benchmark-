import type { Timeline } from "@/lib/timeline";
import { clock as formatClock, phaseLabel } from "@/lib/format";
import { clock, goLive, pause, play, seek } from "@/state/clock";
import { useLab } from "@/state/lab";
import { useStore } from "@/state/store";

const SPEEDS = [0.1, 0.5, 1, 4];

/** Video-player style control. Moves every chart and diagram to the same recorded moment. */
export function Transport() {
  const { sides } = useLab();
  const state = useStore(clock);
  const lines = [sides.kafka.timeline, sides.rabbitmq.timeline].filter((l) => l !== null);
  if (lines.length === 0) return null;
  const running = lines.some((l) => !l.finished);
  const span = state.end - state.start || 1;
  const place = (t: number) => ((t - state.start) / span) * 100;

  return (
    <div className="sticky bottom-0 z-30 border-t border-line-strong bg-white/95 px-4 py-2.5 backdrop-blur sm:px-6">
      <div className="mx-auto flex max-w-[1500px] flex-wrap items-center gap-x-4 gap-y-2">
        <button
          type="button" onClick={state.playing ? pause : play}
          aria-label={state.playing ? "Pause the view" : "Play the recording"}
          title={running ? "Moves this view only. The test keeps running." : undefined}
          className="grid size-10 shrink-0 place-items-center rounded-full bg-ink text-white"
        >
          <svg viewBox="0 0 16 16" className="size-4 fill-current" aria-hidden>
            {state.playing ? <path d="M3 2h4v12H3zM9 2h4v12H9z" /> : <path d="M4 2l10 6-10 6z" />}
          </svg>
        </button>
        <output className="w-16 shrink-0 text-right font-medium tabular-nums">{formatClock(state.t)}</output>

        <div className="relative min-w-60 flex-1">
          <div className="space-y-0.5">
            {lines.map((line) => <PhaseTrack key={line.trial} line={line} place={place} />)}
          </div>
          <span aria-hidden className="pointer-events-none absolute -inset-y-1 w-0.5 bg-ink"
            style={{ left: `${place(state.t)}%` }} />
          <input
            type="range" min={state.start} max={state.end} step={0.05} value={state.t}
            aria-label="Move through the recording" aria-valuetext={formatClock(state.t)}
            onChange={(e) => seek(Number(e.target.value))}
            className="absolute inset-0 h-full w-full cursor-pointer opacity-0"
          />
        </div>

        <label className="flex items-center gap-2 text-sm text-muted">
          Speed
          <select className="field w-20" value={state.speed}
            onChange={(e) => clock.update({ speed: Number(e.target.value) })}>
            {SPEEDS.map((s) => <option key={s} value={s}>{s}×</option>)}
          </select>
        </label>
        {running && (
          <button type="button" onClick={goLive} aria-pressed={state.live}
            className="h-9 rounded-md border border-line px-3 text-sm font-medium aria-pressed:border-good aria-pressed:text-good">
            Follow live
          </button>
        )}
      </div>
    </div>
  );
}

function PhaseTrack({ line, place }: { line: Timeline; place: (t: number) => number }) {
  const strong = line.broker === "kafka" ? "bg-kafka text-white" : "bg-rabbit text-white";
  const soft = line.broker === "kafka" ? "bg-kafka/15 text-ink" : "bg-rabbit/15 text-ink";
  return (
    <div className="relative h-4.5 overflow-hidden rounded-[3px] bg-page">
      {line.phases.map((phase) => (
        <span
          key={phase.name} title={phaseLabel(phase.name)}
          className={`absolute inset-y-0 truncate border-r border-white px-1.5 text-[11px] leading-4.5 ${phase.name === "load" ? strong : soft}`}
          style={{ left: `${place(phase.start)}%`, width: `${place(phase.end) - place(phase.start)}%` }}
        >
          {place(phase.end) - place(phase.start) > 5 && (phaseLabel(phase.name))}
        </span>
      ))}
      {line.faults.map((fault) => (
        <span key={fault.t} title={`Fault: ${fault.action}`} className="absolute inset-y-0 w-1 bg-bad"
          style={{ left: `${place(fault.t)}%` }} />
      ))}
    </div>
  );
}
