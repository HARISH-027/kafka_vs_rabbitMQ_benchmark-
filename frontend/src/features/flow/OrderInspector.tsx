import { type FormEvent, useEffect, useState } from "react";
import { api } from "@/api/client";
import type { Broker, OrderAttempt, OrderStory } from "@/api/types";
import { BrokerMark, Button, Card, Notice } from "@/components/ui";
import { BROKERS, STATE } from "@/lib/broker";
import { count, NONE, number } from "@/lib/format";
import { useLab } from "@/state/lab";

type Stories = Partial<Record<Broker, OrderStory>>;
const REFRESH_MS = 2000;

/** The same order in both brokers, on one millisecond scale. */
export function OrderInspector({ position, choose }: { position: number; choose: (n: number) => void }) {
  const { sides } = useLab();
  const [stories, setStories] = useState<Stories>({});
  const [error, setError] = useState<string | null>(null);
  const [draft, setDraft] = useState(String(position));
  const kafka = sides.kafka.trial?.id;
  const rabbit = sides.rabbitmq.trial?.id;
  const running = [sides.kafka, sides.rabbitmq].some((s) => s.timeline && !s.timeline.finished);

  useEffect(() => setDraft(String(position)), [position]);
  useEffect(() => {
    let stale = false;
    const load = async () => {
      const entries = await Promise.all(
        Object.entries({ kafka, rabbitmq: rabbit }).filter((e): e is [string, string] => Boolean(e[1]))
          .map(async ([b, id]) => [b, await api.order(id, position).catch((e: Error) => e)] as const),
      );
      if (stale) return;
      const failed = entries.find((e) => e[1] instanceof Error);
      setError(failed && entries.length === 1 ? (failed[1] as Error).message : null);
      setStories(Object.fromEntries(entries.filter((e) => !(e[1] instanceof Error))) as Stories);
    };
    void load();
    const timer = running ? window.setInterval(() => void load(), REFRESH_MS) : 0;
    return () => {
      stale = true;
      window.clearInterval(timer);
    };
  }, [kafka, rabbit, position, running]);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    const n = Number(draft);
    if (Number.isInteger(n) && n > 0) choose(n);
  };
  const shown = Object.values(stories);
  const longest = Math.max(1, ...shown.flatMap((s) => [s.times.confirmed ?? 0, ...s.services.flatMap((v) => v.attempts.map((a) => a.done ?? 0))]));

  return (
    <Card title="Follow one order" help="The same order, byte for byte, went through both brokers. Bars use one time scale, so you can compare them directly."
      aside={
        <form onSubmit={submit} className="flex items-end gap-2">
          <label className="text-sm text-muted">Order number<input className="field mt-1 w-28" inputMode="numeric" value={draft} onChange={(e) => setDraft(e.target.value)} /></label>
          <Button type="submit">Show</Button>
        </form>
      }>
      {error && <Notice tone="warn">{error}</Notice>}
      <div className="grid gap-8 lg:grid-cols-2">
        {BROKERS.map((b) => (
          <div key={b}>
            <BrokerMark broker={b} />
            {stories[b] ? <Waterfall story={stories[b]} longest={longest} />
              : <p className="mt-3 text-sm text-muted">Not run yet for this comparison.</p>}
          </div>
        ))}
      </div>
      <ul className="mt-5 flex flex-wrap gap-x-5 gap-y-1 text-sm text-muted">
        <Key color={STATE.waiting.color} text="Travelling or waiting" />
        <Key color={STATE.processing.color} text="Service working" />
        <Key color={STATE.failed.color} text="Failed attempt" />
        <Key color={STATE.published.color} text="Broker confirmed storage" />
      </ul>
    </Card>
  );
}

const Key = ({ color, text }: { color: string; text: string }) => (
  <li className="flex items-center gap-1.5"><span aria-hidden className="size-2.5 rounded-[2px]" style={{ background: color }} />{text}</li>
);

function Waterfall({ story, longest }: { story: OrderStory; longest: number }) {
  const place = (ms: number) => `${(ms / longest) * 100}%`;
  const confirmed = story.times.confirmed;
  return (
    <div className="mt-3 space-y-2 text-sm">
      <p className="text-muted tabular-nums">{story.event_id}, {story.status}{confirmed !== null && ` after ${number(confirmed)} ms`}</p>
      <div className="relative">
        {confirmed !== null && <span title="Broker confirmed" className="absolute inset-y-0 z-10 w-0.5" style={{ left: `calc(6.5rem + (100% - 11.5rem) * ${confirmed / longest})`, background: STATE.published.color }} />}
        {story.services.map(({ service, attempts }) => (
          <div key={service} className="grid grid-cols-[6rem_1fr_4.5rem] items-center gap-2 py-1">
            <span className="capitalize">{service}</span>
            <span className="relative h-4 rounded-[3px] bg-page">
              {attempts.map((a, i) => <Bars key={`${a.attempt}-${a.done}`} attempt={a} from={i === 0 ? 0 : (attempts[i - 1]?.done ?? 0)} place={place} />)}
            </span>
            <span className="text-right tabular-nums">{attempts.length ? `${number(attempts.at(-1)?.done)} ms` : "Waiting"}</span>
          </div>
        ))}
      </div>
      <details>
        <summary className="cursor-pointer text-muted">Message contents and every attempt</summary>
        <Evidence story={story} />
      </details>
    </div>
  );
}

function Bars({ attempt, from, place }: { attempt: OrderAttempt; from: number; place: (ms: number) => string }) {
  const begin = attempt.started ?? 0;
  const end = attempt.done ?? begin;
  const bad = attempt.outcome === "failed_attempt" || attempt.outcome === "dead_lettered";
  return (
    <>
      <span className="absolute inset-y-1 rounded-[2px] opacity-60" style={{ left: place(from), width: place(Math.max(0, begin - from)), background: STATE.waiting.color }} />
      <span title={attempt.outcome} className="absolute inset-y-0 min-w-0.5 rounded-[3px]" style={{ left: place(begin), width: place(end - begin), background: bad ? STATE.failed.color : STATE.processing.color }} />
    </>
  );
}

function Evidence({ story }: { story: OrderStory }) {
  return (
    <div className="mt-2 space-y-3">
      <table className="w-full text-xs tabular-nums">
        <thead className="text-left text-muted"><tr>{["Service", "Try", "Worker", story.broker === "kafka" ? "Partition, offset" : "Delivery tag", "Result", "Acknowledged"].map((h) => <th key={h} className="py-1 pr-2 font-medium">{h}</th>)}</tr></thead>
        <tbody>
          {story.services.flatMap((s) => s.attempts.map((a) => (
            <tr key={`${s.service}-${a.attempt}-${a.done}`} className="border-t border-line">
              <td className="py-1 pr-2 capitalize">{s.service}</td><td>{a.attempt}</td><td>{a.worker + 1}</td>
              <td>{a.partition === null ? count(a.offset) : `${a.partition}, ${count(a.offset)}`}</td>
              <td>{a.outcome.replace("_", " ")}</td>
              <td>{s.acknowledged === null ? NONE : `${number(s.acknowledged)} ms`}</td>
            </tr>
          )))}
        </tbody>
      </table>
      <p className="text-xs text-muted">Acknowledged is when the worker told the broker it was done{story.broker === "kafka" ? ". Kafka workers do this in batches, so it comes later." : "."}</p>
      <pre className="overflow-x-auto rounded-md bg-page p-3 font-mono text-xs">{JSON.stringify(story.payload, null, 1)}</pre>
      <p className="font-mono text-xs break-all text-muted">sha256 {story.sha256}, {count(story.payload_bytes)} bytes</p>
    </div>
  );
}
