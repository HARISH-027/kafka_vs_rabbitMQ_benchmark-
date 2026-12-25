import {
  type Edge, Handle, type Node, type NodeProps, Position, ReactFlow, ViewportPortal,
} from "@xyflow/react";
import { useMemo } from "react";
import type { Broker, SampleData, ServiceName } from "@/api/types";
import { BROKER, SERVICES, STATE } from "@/lib/broker";
import { count } from "@/lib/format";
import { sampleAt } from "@/lib/timeline";
import { clock } from "@/state/clock";
import { useLab } from "@/state/lab";
import { useStore } from "@/state/store";
import { type Token, tokensAt } from "./tokens";

const SIZE = { producer: [116, 84], hub: [176, 330], store: [168, 72], service: [150, 72] } as const;
const ROW = 86;
const X = { producer: 0, hub: 250, store: 566, service: 850 };
const rowY = (index: number) => index * ROW;
const MIDDLE = rowY(1.5) + SIZE.store[1] / 2;

interface BoxContent {
  title: string;
  lines: string[];
  color: string;
  size: readonly [number, number];
  tone?: "paused" | "busy";
  detail?: string[];
}

/** React Flow requires node data to be an open record. */
type BoxData = BoxContent & Record<string, unknown>;

function Box({ data }: NodeProps<Node<BoxData>>) {
  return (
    <div
      className={`flex flex-col justify-center rounded-lg border bg-white px-3 text-left ${data.tone === "paused" ? "border-dashed" : ""}`}
      style={{ width: data.size[0], height: data.size[1], borderColor: data.tone === "paused" ? STATE.waiting.color : `${data.color}66` }}
    >
      <Handle type="target" position={Position.Left} />
      <p className="text-sm font-semibold first-letter:uppercase">{data.title}</p>
      {data.lines.map((line) => <p key={line} className="text-xs leading-5 text-muted tabular-nums">{line}</p>)}
      {data.detail && (
        <div className="mt-2 grid grid-cols-2 gap-1">
          {data.detail.map((d) => <span key={d} className="rounded-[3px] px-1.5 py-1 text-[11px] tabular-nums" style={{ background: `${data.color}14` }}>{d}</span>)}
        </div>
      )}
      <Handle type="source" position={Position.Right} />
    </div>
  );
}

const NODE_TYPES = { box: Box };

/** One broker's real topology, with counts from the sample under the time cursor. */
export function FlowMap({ broker, pick }: { broker: Broker; pick: (seq: number) => void }) {
  const { sides } = useLab();
  const { t } = useStore(clock);
  const { timeline, trial } = sides[broker];
  const sample = sampleAt(timeline, t);
  const nodes = useMemo(() => buildNodes(broker, sample?.data ?? null, trial?.config.workers_per_service ?? 1), [broker, sample, trial]);
  const edges = useMemo(() => buildEdges(broker), [broker]);
  const tokens = timeline ? tokensAt(timeline.traces, t) : [];

  return (
    <div className="overflow-x-auto"><div className="h-[400px] min-w-[760px]" role="group" aria-label={`${BROKER[broker].name} message flow`}>
      <ReactFlow
        nodes={nodes} edges={edges} nodeTypes={NODE_TYPES} fitView fitViewOptions={{ padding: 0.05, maxZoom: 1.1 }}
        nodesDraggable={false} nodesConnectable={false} elementsSelectable={false} zoomOnScroll={false}
        preventScrolling={false} minZoom={0.3} maxZoom={2}
      >
        <ViewportPortal>
          {tokens.map((token) => <Dot key={token.id} token={token} pick={pick} />)}
        </ViewportPortal>
      </ReactFlow>
    </div></div>
  );
}

function buildNodes(broker: Broker, data: SampleData | null, workers: number): Node<BoxData>[] {
  const { color } = BROKER[broker];
  const kafka = broker === "kafka";
  const node = (id: string, x: number, y: number, box: Omit<BoxContent, "color">): Node<BoxData> => ({
    id, type: "box", position: { x, y }, data: { ...box, color },
  });
  const lanes = data?.native?.lanes ?? [];
  const nodes = [
    node("producer", X.producer, MIDDLE - SIZE.producer[1] / 2, {
      title: "Orders", size: SIZE.producer,
      lines: [`${count(data?.counts?.attempted ?? 0)} sent`, `${count(data?.counts?.confirmed ?? 0)} accepted`],
    }),
    node("hub", X.hub, MIDDLE - SIZE.hub[1] / 2, {
      title: kafka ? "Topic" : "Fanout exchange", size: SIZE.hub,
      lines: kafka ? [`One log, ${lanes.length || "no"} partitions`, "Services read their own place"] : ["Copies each order", "into all four queues"],
      detail: kafka ? lanes.slice(0, 16).map((l) => `P${l.partition}  ${count(l.end - l.start)}`) : undefined,
    }),
  ];
  SERVICES.forEach((service, i) => {
    nodes.push(
      node(`store-${service}`, X.store, rowY(i), { size: SIZE.store, ...storeText(data, service, kafka) }),
      node(service, X.service, rowY(i), {
        title: service, size: SIZE.service, tone: isPaused(data, service) ? "paused" : undefined,
        lines: [`${count(data?.counts?.services[service] ?? 0)} done`, isPaused(data, service) ? "Paused" : `${workers} worker${workers > 1 ? "s" : ""}`],
      }),
    );
  });
  return nodes;
}

function storeText(data: SampleData | null, service: ServiceName, kafka: boolean) {
  if (kafka) {
    const lag = data?.native?.waiting[service];
    return { title: "Consumer group", lines: [`${count(lag ?? null)} not yet committed`] };
  }
  const queue = data?.native?.queues?.find((q) => q.service === service);
  return { title: "Queue", lines: [`${count(queue?.ready)} ready`, `${count(queue?.unacked)} being handled`] };
}

const isPaused = (data: SampleData | null, service: ServiceName) =>
  Object.entries(data?.workers ?? {}).some(([name, w]) => name.startsWith(`${service}-`) && w.paused);

function buildEdges(broker: Broker): Edge[] {
  const style = { stroke: BROKER[broker].color, strokeOpacity: 0.35, strokeWidth: 1.5 };
  const edge = (source: string, target: string): Edge => ({ id: `${source}>${target}`, source, target, style, type: "straight" });
  return [
    edge("producer", "hub"),
    ...SERVICES.flatMap((s) => [edge("hub", `store-${s}`), edge(`store-${s}`, s)]),
  ];
}

/** Position along the drawn edges, in the map's own coordinates. */
function locate({ leg, service, progress }: Token): [number, number] {
  const mix = (a: number, b: number, p: number) => a + (b - a) * p;
  if (leg === "publish") return [mix(X.producer + SIZE.producer[0], X.hub, progress), MIDDLE];
  const y = rowY(SERVICES.indexOf(service as ServiceName)) + SIZE.store[1] / 2;
  if (leg === "deliver") return [mix(X.hub + SIZE.hub[0], X.store, progress), mix(MIDDLE, y, progress)];
  return [mix(X.store + SIZE.store[0], X.service, progress), y];
}

function Dot({ token, pick }: { token: Token; pick: (seq: number) => void }) {
  const [x, y] = locate(token);
  return (
    <button
      type="button" onClick={() => pick(token.seq)} tabIndex={-1} aria-label={`Order ${token.seq}`}
      className="nopan pointer-events-auto absolute size-3 rounded-full ring-2 ring-white"
      style={{ transform: `translate(${x - 6}px, ${y - 6}px)`, background: token.color }}
    />
  );
}
