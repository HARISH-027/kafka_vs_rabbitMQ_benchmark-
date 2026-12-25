import {
  createContext, type ReactNode, useCallback, useContext, useEffect, useMemo, useState,
} from "react";
import { api } from "@/api/client";
import type {
  Broker, Capabilities, Comparison, Experiment, ExperimentListItem, LabState, MetricDef, Trial,
} from "@/api/types";
import type { Timeline } from "@/lib/timeline";
import { playFrom, setRange } from "./clock";
import { type Link, useTrial } from "./telemetry";

const POLL_MS = 1500;

export interface Side {
  trial: Trial | undefined;
  timeline: Timeline | null;
  link: Link;
  receivedAt: number;
}

interface Lab {
  capabilities: Capabilities;
  metric: (key: string) => MetricDef;
  state: LabState;
  runs: ExperimentListItem[];
  experiment: Experiment | null;
  /** The pair on screen: one trial per broker, same variant and repetition. */
  sides: Record<Broker, Side>;
  comparison: Comparison | null;
  variant: string;
  repetition: number;
  /** Play a run from its first measured order as soon as it has loaded. */
  replay: (experiment: string) => void;
  choose: (variant: string, repetition: number) => void;
  open: (id: string) => void;
  refresh: () => Promise<void>;
}

const Context = createContext<Lab | null>(null);

export function useLab(): Lab {
  const lab = useContext(Context);
  if (!lab) throw new Error("useLab needs LabProvider");
  return lab;
}

interface Props {
  capabilities: Capabilities;
  selected: string | null;
  open: (id: string) => void;
  children: ReactNode;
}

export function LabProvider({ capabilities, selected, open, children }: Props) {
  const [state, setState] = useState<LabState>({ experiment: null, trials: {} });
  const [runs, setRuns] = useState<ExperimentListItem[]>([]);
  const [experiment, setExperiment] = useState<Experiment | null>(null);
  const [choice, setChoice] = useState<{ variant: string; repetition: number } | null>(null);

  const shown = selected ?? state.experiment ?? runs[0]?.id ?? null;

  const refresh = useCallback(async () => {
    const [nextState, nextRuns] = await Promise.all([api.state(), api.runs()]);
    setState(nextState);
    setRuns(nextRuns);
    const id = selected ?? nextState.experiment ?? nextRuns[0]?.id;
    setExperiment(id ? await api.run(id) : null);
  }, [selected]);

  useEffect(() => {
    let stopped = false;
    let timer = 0;
    const loop = async () => {
      // A failed poll keeps the last good data; the connection badge shows the problem.
      await refresh().catch(() => undefined);
      if (!stopped) timer = window.setTimeout(loop, POLL_MS);
    };
    void loop();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
    };
  }, [refresh]);

  const [replaying, setReplaying] = useState<string | null>(null);
  useEffect(() => setChoice(null), [shown]);

  const latest = experiment?.trials[experiment.trials.length - 1];
  const variant = choice?.variant ?? latest?.variant ?? "base";
  const repetition = choice?.repetition ?? latest?.repetition ?? 0;
  const pick = (broker: Broker) =>
    experiment?.trials.findLast(
      (t) => t.broker === broker && t.variant === variant && t.repetition === repetition,
    );
  const kafkaTrial = pick("kafka");
  const rabbitTrial = pick("rabbitmq");
  const kafka = useTrial(kafkaTrial?.id);
  const rabbit = useTrial(rabbitTrial?.id);

  useEffect(() => {
    const lines = [kafka.timeline, rabbit.timeline].filter((l) => l !== null);
    if (lines.length === 0) return;
    setRange(Math.min(...lines.map((l) => l.start)), Math.max(...lines.map((l) => l.end)),
      lines.find((l) => !l.finished)?.end ?? null);
  }, [kafka.timeline, rabbit.timeline]);

  // Start a requested replay once every recording of that run has arrived.
  useEffect(() => {
    if (!replaying || experiment?.id !== replaying) return;
    if ((kafkaTrial && !kafka.timeline) || (rabbitTrial && !rabbit.timeline)) return;
    setReplaying(null);
    playFrom(0);
  }, [replaying, experiment, kafkaTrial, rabbitTrial, kafka.timeline, rabbit.timeline]);

  const metrics = useMemo(
    () => new Map(capabilities.metrics.map((m) => [m.key, m])), [capabilities],
  );

  const lab: Lab = {
    capabilities, state, runs, experiment, variant, repetition, open, refresh,
    metric: (key) => {
      const found = metrics.get(key);
      if (!found) throw new Error(`Unknown metric ${key}`);
      return found;
    },
    sides: { kafka: { trial: kafkaTrial, ...kafka }, rabbitmq: { trial: rabbitTrial, ...rabbit } },
    comparison: experiment?.comparisons[variant] ?? null,
    replay: setReplaying,
    choose: (v, r) => setChoice({ variant: v, repetition: r }),
  };
  return <Context.Provider value={lab}>{children}</Context.Provider>;
}
