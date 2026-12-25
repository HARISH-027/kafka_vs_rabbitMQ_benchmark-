/** Shapes returned by the API. Kept in step with src/brokerbench/core/models.py. */

export type Broker = "kafka" | "rabbitmq";
export type ServiceName = "payment" | "inventory" | "notification" | "analytics";
export type FaultAction = "pause" | "resume" | "delay" | "failure" | "crash" | "restart_broker";

export interface Fault {
  anchor: "load_start" | "load_end";
  offset_s: number;
  action: FaultAction;
  services: number[];
  value: number;
}

export interface RunConfig {
  events: number;
  payload_bytes: number;
  rate: number | null;
  seed: number;
  events_per_order: number;
  pinned_order: number;
  producers: number;
  max_outstanding: number;
  workers_per_service: number;
  concurrency: number;
  handler_delay_ms: number;
  failure_rate: number;
  retry_cap: number;
  retry_backoff_ms: number;
  partitions: number;
  linger_ms: number;
  commit_interval_ms: number;
  idle_s: number;
  warmup_s: number;
  drain_timeout_s: number;
  cooldown_s: number;
  cleanup_s: number;
  replay_check: boolean;
  spike: { start_s: number; duration_s: number; multiplier: number } | null;
  faults: Fault[];
  slo: { min_rate_pct: number; max_p99_ms: number; max_backlog_growth_pct: number };
}

export interface ExperimentRequest {
  name: string;
  preset: string;
  brokers: Broker[];
  mode: "isolated" | "live";
  plan: "repeat" | "sweep" | "stress";
  repetitions: number;
  config: RunConfig;
  sweep_field: string | null;
  sweep_values: number[];
}

export interface Estimate {
  trials: number;
  seconds: number;
  orders: number;
  service_tasks: number;
  peak_disk_bytes: number;
  heavy: boolean;
  allowed: boolean;
  problems: string[];
}

export interface Preset {
  key: string;
  title: string;
  purpose: string;
  group: "Demo" | "Lab" | "Formal";
  request: ExperimentRequest;
  estimate: Estimate;
}

export interface MetricDef {
  key: string;
  group: string;
  label: string;
  unit: string;
  better: "high" | "low" | "context";
  explain: string;
  formula: string;
  source: string;
  visual: string;
}

export interface Capabilities {
  version: string;
  heavy_allowed: boolean;
  metrics: MetricDef[];
}

export interface LatencyStats {
  count: number;
  mean: number | null;
  p50: number | null;
  p95: number | null;
  p99: number | null;
  max: number | null;
  histogram?: number[];
  services?: Record<ServiceName, LatencyStats>;
}

export interface Stage {
  stage: string;
  mono_ns: number;
  at: string;
  memory: number | null;
  disk: number | null;
  pending: number | null;
  retained: number | null;
}

export interface TrialSummary {
  metrics: Record<string, { value: number | null; reason: string | null }>;
  latency: Record<string, LatencyStats>;
  services: {
    service: ServiceName;
    completed: number;
    deliveries: number;
    failed_attempts: number;
    dead_lettered: number;
    duplicates: number;
    per_worker: Record<string, number>;
  }[];
  slo: {
    verdict: "pass" | "fail" | "not_applicable";
    reasons: string[];
    window_s?: number;
    windows: { rate_pct: number | null; p99_ms: number | null; backlog_growth_pct: number }[];
  };
  stages: Stage[];
  phases: { name: string; start_ns: number; seconds: number }[];
  flags: { level: "warning" | "invalid"; code: string; text: string }[];
}

export type Status = "queued" | "running" | "completed" | "aborted" | "failed" | "interrupted";

export interface Trial {
  id: string;
  broker: Broker;
  variant: string;
  repetition: number;
  position: number;
  mode: "isolated" | "live";
  status: Status;
  note: string | null;
  config: RunConfig;
  fixture: string | null;
  summary: TrialSummary | null;
}

export interface BrokerStats {
  n: number;
  median: number | null;
  q1: number | null;
  q3: number | null;
  runs: (number | null)[];
}

export interface ComparisonRow {
  key: string;
  kafka: BrokerStats;
  rabbitmq: BrokerStats;
  difference: number | null;
  difference_pct: number | null;
  verdict: Broker | "inconclusive" | "context";
}

export interface Comparison {
  trials: number;
  usable: number;
  pairs: number;
  inputs_match: boolean;
  note: string;
  rows: ComparisonRow[];
}

export interface ExperimentHead {
  id: string;
  name: string;
  preset: string;
  status: Status;
  note: string | null;
  created_utc: string;
  config_hash: string;
  request: ExperimentRequest;
}

export interface ExperimentListItem extends ExperimentHead {
  trial_count: number;
  brokers: string | null;
}

export interface Experiment extends ExperimentHead {
  manifest: Record<string, unknown> | null;
  trials: Trial[];
  comparisons: Record<string, Comparison>;
}

export interface LabState {
  experiment: string | null;
  trials: Partial<Record<Broker, string>>;
}

export interface OrderAttempt {
  worker: number;
  attempt: number;
  outcome: "success" | "failed_attempt" | "dead_lettered" | "duplicate";
  redelivered: boolean;
  corrupt: boolean;
  partition: number | null;
  offset: number;
  received: number | null;
  started: number | null;
  done: number | null;
}

export interface OrderStory {
  trial: string;
  broker: Broker;
  position: number;
  event_id: string;
  order_id: string;
  payload: Record<string, unknown> | string;
  payload_bytes: number;
  sha256: string;
  status: string;
  times: { due: number | null; sent: number | null; confirmed: number | null };
  services: { service: ServiceName; attempts: OrderAttempt[]; acknowledged: number | null }[];
}

/* Telemetry ------------------------------------------------------------------------------- */

export interface WindowStats {
  count: number;
  p50: number | null;
  p95: number | null;
  p99: number | null;
}

export interface Lane {
  partition: number;
  start: number;
  end: number;
  cursors: Record<ServiceName, number>;
}

export interface Queue {
  service: ServiceName;
  ready: number | null;
  unacked: number | null;
}

export interface SampleData {
  counts: null | {
    attempted: number;
    confirmed: number;
    unique_completions: number;
    full_orders: number;
    pending: number;
    rejected: number;
    uncertain: number;
    failed_attempts: number;
    dead_lettered: number;
    duplicates: number;
    services: Record<ServiceName, number>;
  };
  rates: null | Record<"attempted" | "confirmed" | "unique_completions" | "full_orders", number>;
  latency: null | { completion: WindowStats; confirm: WindowStats };
  broker: null | Record<string, number | null>;
  disk: null | { allocated: number; apparent: number };
  clients: Record<string, { cpu_cores: number | null; cpu_pct: number | null }>;
  host: {
    cpu_pct: number | null;
    memory_total: number;
    memory_available: number;
    io_pressure: number | null;
    disk_free: number;
    disk_total: number;
    gpu: null | {
      name: string;
      utilization_pct: number;
      memory_used_mib: number;
      memory_total_mib: number;
    };
    gpu_reason: string | null;
  };
  runtime: null | Record<string, number | null>;
  native: null | {
    lanes?: Lane[];
    queues?: Queue[];
    waiting: Record<ServiceName, number | null>;
    retained: number | null;
  };
  workers: Record<string, { partitions: number[]; paused: boolean }>;
}

export interface TraceItem {
  seq: number;
  stage: "confirmed" | "success" | "failed_attempt" | "dead_lettered" | "duplicate";
  at: number;
  sent?: number;
  service?: ServiceName;
  worker?: number;
  partition?: number;
  received?: number;
}

export interface TelemetryEvent {
  trial: string;
  broker: Broker;
  seq: number;
  phase: string;
  kind: string;
  timestamp_utc: string;
  mono_ns: number;
  // The payload depends on `kind`; lib/timeline.ts is the only place that narrows it.
  data: unknown;
  missing: Record<string, string>;
}
