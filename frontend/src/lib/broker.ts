import type { Broker, ServiceName } from "@/api/types";

export const BROKERS: Broker[] = ["kafka", "rabbitmq"];
export const SERVICES: ServiceName[] = ["payment", "inventory", "notification", "analytics"];

export const BROKER = {
  kafka: { name: "Kafka", color: "#1f6feb", tint: "#e8f0fe", steps: ["#1f6feb", "#7fadf5", "#c5dafb"] },
  rabbitmq: { name: "RabbitMQ", color: "#e8590c", tint: "#fdeee5", steps: ["#e8590c", "#f3a071", "#fad3bd"] },
} as const satisfies Record<Broker, { name: string; color: string; tint: string; steps: string[] }>;

export const other = (broker: Broker): Broker => (broker === "kafka" ? "rabbitmq" : "kafka");

/** Order states. Always shown with their label, never by colour alone. */
export const STATE = {
  published: { label: "Published", color: "#1f6feb" },
  waiting: { label: "Waiting", color: "#b7791f" },
  processing: { label: "Processing", color: "#6a4ce2" },
  done: { label: "Done", color: "#0b8a3a" },
  failed: { label: "Failed", color: "#d92d20" },
  retry: { label: "Retry", color: "#c2410c" },
} as const;
