import { useState } from "react";
import { api } from "@/api/client";
import { Button } from "./ui";

/** Really stops the test, unlike the player below, which only pauses the view. */
export function StopButton({ className = "" }: { className?: string }) {
  const [state, setState] = useState<"ready" | "stopping" | string>("ready");
  const stop = async () => {
    if (!window.confirm("Stop this test now? The broker being tested will have no result.")) return;
    setState("stopping");
    // The button disappears once the runner confirms that nothing is running.
    await api.cancel().catch((e: Error) => setState(`Not stopped: ${e.message}`));
  };
  const failed = state !== "ready" && state !== "stopping";
  return (
    <span className={`flex items-center gap-3 ${className}`}>
      {failed && <span role="alert" className="text-bad">{state}</span>}
      <Button look="danger" disabled={state === "stopping"} onClick={() => void stop()}>
        {state === "stopping" ? "Stopping..." : "Stop test"}
      </Button>
    </span>
  );
}
