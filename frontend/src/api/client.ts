import type {
  Broker,
  Capabilities,
  Estimate,
  Experiment,
  ExperimentListItem,
  ExperimentRequest,
  FaultAction,
  LabState,
  OrderStory,
  Preset,
  SampleData,
  TelemetryEvent,
} from "./types";

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

async function call<T>(method: "GET" | "POST", path: string, body?: unknown): Promise<T> {
  const response = await fetch(`/api${path}`, {
    method,
    headers: body === undefined ? {} : { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok) throw new ApiError(response.status, await errorText(response));
  return (await response.json()) as T;
}

/** FastAPI returns a string for our own errors and a list for validation errors. */
async function errorText(response: Response): Promise<string> {
  try {
    const { detail } = (await response.json()) as { detail: string | { msg: string }[] };
    return typeof detail === "string" ? detail : detail.map((d) => d.msg).join(". ");
  } catch {
    return `The server answered with an error (${response.status})`;
  }
}

export const api = {
  signIn: (token: string) => call<{ ok: boolean }>("POST", "/session", { token }),
  capabilities: () => call<Capabilities>("GET", "/capabilities"),
  presets: () => call<Preset[]>("GET", "/presets"),
  state: () => call<LabState>("GET", "/state"),
  host: () => call<{ host: SampleData["host"]; gpu: unknown }>("GET", "/host"),
  validate: (request: ExperimentRequest) => call<Estimate>("POST", "/runs/validate", request),
  start: (request: ExperimentRequest) => call<{ id: string }>("POST", "/runs", request),
  runOther: (id: string, broker: Broker) =>
    call<{ id: string }>("POST", `/runs/${id}/brokers/${broker}`),
  cancel: () => call<{ ok: boolean }>("POST", "/cancel"),
  runs: () => call<ExperimentListItem[]>("GET", "/runs"),
  run: (id: string) => call<Experiment>("GET", `/runs/${id}`),
  telemetry: (trial: string) => call<TelemetryEvent[]>("GET", `/trials/${trial}/telemetry`),
  order: (trial: string, position: number) =>
    call<OrderStory>("GET", `/trials/${trial}/orders/${position}`),
  act: (trial: string, action: FaultAction, services: number[], value = 0) =>
    call<{ ok: boolean }>("POST", `/trials/${trial}/actions`, { action, services, value }),
};

export const exportUrl = (id: string, kind: string) => `/api/runs/${id}/exports/${kind}`;

export function openStream(trial: string, after: number): WebSocket {
  const scheme = location.protocol === "https:" ? "wss" : "ws";
  return new WebSocket(`${scheme}://${location.host}/ws/trials/${trial}?after=${after}`);
}
