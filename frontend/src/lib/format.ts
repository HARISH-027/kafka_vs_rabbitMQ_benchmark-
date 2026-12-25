const integer = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });

export const NONE = "N/A";

export function count(value: number | null | undefined): string {
  return value == null ? NONE : integer.format(value);
}

export function number(value: number | null | undefined): string {
  if (value == null) return NONE;
  const size = Math.abs(value);
  if (size >= 1000 || Number.isInteger(value)) return integer.format(value);
  return value.toFixed(size >= 100 ? 0 : size >= 10 ? 1 : 2);
}

export function bytes(value: number | null | undefined, suffix = ""): string {
  if (value == null) return NONE;
  let size = value;
  for (const unit of ["B", "KiB", "MiB"]) {
    if (Math.abs(size) < 1024) return `${size.toFixed(unit === "B" ? 0 : 1)} ${unit}${suffix}`;
    size /= 1024;
  }
  return `${size.toFixed(2)} GiB${suffix}`;
}

/** Any metric value with its unit, e.g. "12.4 ms" or "1.2 GiB". */
export function withUnit(value: number | null | undefined, unit: string): string {
  if (value == null) return NONE;
  if (unit === "bytes") return bytes(value);
  if (unit === "bytes/s") return bytes(value, "/s");
  if (unit === "%") return `${number(value)}%`;
  if (unit === "x") return `${number(value)}×`;
  if (unit === "count") return number(value);
  return `${number(value)} ${unit}`;
}

export function duration(seconds: number): string {
  if (seconds < 90) return `${Math.round(seconds)} s`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 90) return `${minutes} min`;
  return `${Math.floor(minutes / 60)} h ${minutes % 60} min`;
}

/** Run-relative clock: orders start at 0:00.0. */
export function clock(seconds: number): string {
  const size = Math.abs(seconds);
  const minutes = Math.floor(size / 60);
  return `${seconds < 0 ? "−" : ""}${minutes}:${(size % 60).toFixed(1).padStart(4, "0")}`;
}

export function when(iso: string): string {
  return new Date(iso).toLocaleString("en-IN", {
    day: "numeric", month: "short", hour: "2-digit", minute: "2-digit",
  });
}

const PHASE: Record<string, string> = {
  starting: "Broker start", idle: "Idle", connecting: "Connect", warmup: "Warm-up",
  load: "Orders flowing", drain: "Catch-up", cooldown: "Cool-down", cleanup: "Clean-up",
};

export const phaseLabel = (name: string): string => PHASE[name] ?? name;
