import type { ButtonHTMLAttributes, ReactNode } from "react";
import type { Broker } from "@/api/types";
import { BROKER } from "@/lib/broker";

/** Broker identity: shape and name as well as colour. Square for the log, circle for queues. */
export function BrokerMark({ broker, className = "" }: { broker: Broker; className?: string }) {
  const { name, color } = BROKER[broker];
  return (
    <span className={`inline-flex items-center gap-2 font-semibold ${className}`}>
      <span
        aria-hidden
        className={`size-3 shrink-0 ${broker === "kafka" ? "rounded-[2px]" : "rounded-full"}`}
        style={{ background: color }}
      />
      {name}
    </span>
  );
}

export function Card({ title, help, aside, children, className = "" }: {
  title?: ReactNode;
  help?: ReactNode;
  aside?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section className={`min-w-0 rounded-lg border border-line bg-white p-5 ${className}`}>
      {(title || aside) && (
        <header className="mb-3 flex items-start justify-between gap-4">
          <div className="min-w-0">
            {title && <h3 className="font-semibold">{title}</h3>}
            {help && <p className="mt-0.5 max-w-[68ch] text-sm text-muted">{help}</p>}
          </div>
          {aside}
        </header>
      )}
      {children}
    </section>
  );
}

type Look = "primary" | "plain" | "danger" | Broker;

const LOOKS: Record<Look, string> = {
  primary: "bg-ink text-white hover:bg-ink/85",
  plain: "border border-line bg-white hover:bg-page",
  danger: "border border-bad/40 bg-white text-bad hover:bg-bad/5",
  kafka: "bg-kafka text-white hover:brightness-110",
  rabbitmq: "bg-rabbit text-white hover:brightness-110",
};

export function Button({ look = "plain", className = "", ...rest }: {
  look?: Look;
} & ButtonHTMLAttributes<HTMLButtonElement>) {
  return (
    <button
      type="button"
      {...rest}
      className={`inline-flex h-9 items-center justify-center gap-2 rounded-md px-3.5 text-sm font-medium whitespace-nowrap transition-colors disabled:cursor-not-allowed disabled:opacity-45 ${LOOKS[look]} ${className}`}
    />
  );
}

export function Notice({ tone = "info", children }: {
  tone?: "info" | "warn" | "bad";
  children: ReactNode;
}) {
  const look = {
    info: "border-line bg-page text-muted", warn: "border-warn/40 bg-warn/8 text-ink",
    bad: "border-bad/40 bg-bad/6 text-ink",
  }[tone];
  return (
    <p role={tone === "bad" ? "alert" : undefined} className={`rounded-md border px-3.5 py-2.5 text-sm ${look}`}>
      {children}
    </p>
  );
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="grid place-items-center gap-2 rounded-lg border border-dashed border-line-strong px-6 py-14 text-center">
      <p className="font-semibold">{title}</p>
      {children && <div className="max-w-[52ch] text-sm text-muted">{children}</div>}
    </div>
  );
}

/** Two or more mutually exclusive options. */
export function Switch<T extends string | number>({ label, value, options, onChange }: {
  label: string;
  value: T;
  options: { value: T; label: string }[];
  onChange: (value: T) => void;
}) {
  return (
    <div role="group" aria-label={label} className="inline-flex rounded-md border border-line bg-white p-0.5">
      {options.map((option) => (
        <button
          key={option.value}
          type="button"
          aria-pressed={option.value === value}
          onClick={() => onChange(option.value)}
          className="h-8 rounded-[5px] px-3 text-sm whitespace-nowrap text-muted aria-pressed:bg-ink aria-pressed:text-white"
        >
          {option.label}
        </button>
      ))}
    </div>
  );
}

/** Used versus allowed, with the limit always visible. */
export function Meter({ label, value, limit, text, color, mark }: {
  label: string;
  value: number | null;
  limit: number | null;
  text: string;
  color: string;
  mark?: { value: number; label: string };
}) {
  const share = value !== null && limit ? Math.min(1, value / limit) : 0;
  return (
    <div>
      <div className="mb-1.5 flex justify-between gap-3 text-sm">
        <span className="text-muted">{label}</span>
        <span className="font-medium tabular-nums">{text}</span>
      </div>
      <div
        role="meter" aria-label={label} aria-valuemin={0} aria-valuemax={limit ?? 0}
        aria-valuenow={value ?? 0} aria-valuetext={text}
        className="relative h-2.5 rounded-full" style={{ background: `${color}22` }}
      >
        <div className="h-full rounded-full" style={{ width: `${share * 100}%`, background: color }} />
        {mark && limit && (
          <span
            title={mark.label} className="absolute -top-1 h-4.5 w-0.5 bg-ink"
            style={{ left: `${(mark.value / limit) * 100}%` }}
          />
        )}
      </div>
    </div>
  );
}
