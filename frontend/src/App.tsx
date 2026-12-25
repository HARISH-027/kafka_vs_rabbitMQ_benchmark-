import { useCallback, useEffect, useState } from "react";
import { ApiError, api } from "@/api/client";
import type { Capabilities } from "@/api/types";
import { Header, PAGES } from "@/components/Header";
import { SignIn } from "@/components/SignIn";
import { Transport } from "@/components/Transport";
import { Notice } from "@/components/ui";
import { ComparePage } from "@/features/compare/ComparePage";
import { FaultPage } from "@/features/faults/FaultPage";
import { FlowPage } from "@/features/flow/FlowPage";
import { HistoryPage } from "@/features/history/HistoryPage";
import { RunPage } from "@/features/run/RunPage";
import { StoragePage } from "@/features/storage/StoragePage";
import { LabProvider } from "@/state/lab";

/** Address format: #/page/run-id. Without a run id the newest run is shown. */
function readRoute(): { page: string; run: string | null } {
  const [, page = "", run] = location.hash.split("/");
  return { page: PAGES.some(([key]) => key === page) ? page : "compare", run: run || null };
}

const WITH_TIMELINE = new Set(["compare", "flow", "storage", "faults"]);

export function App() {
  const [capabilities, setCapabilities] = useState<Capabilities | null>(null);
  const [problem, setProblem] = useState<"signed-out" | string | null>(null);

  const load = useCallback(async () => {
    const code = location.hash.match(/^#code=(.+)$/)?.[1];
    if (code) {
      history.replaceState(null, "", "/"); // keep the code out of the address bar and history
      await api.signIn(code).catch(() => undefined);
    }
    try {
      setCapabilities(await api.capabilities());
      setProblem(null);
    } catch (e) {
      setProblem(e instanceof ApiError && e.status === 401 ? "signed-out" : (e as Error).message);
    }
  }, []);
  useEffect(() => void load(), [load]);

  if (problem === "signed-out") return <SignIn done={() => void load()} />;
  if (problem) return <main className="p-8"><Notice tone="bad">The lab did not answer: {problem}</Notice></main>;
  return capabilities && <Shell capabilities={capabilities} />;
}

function Shell({ capabilities }: { capabilities: Capabilities }) {
  const [route, setRoute] = useState(readRoute);
  useEffect(() => {
    const update = () => setRoute(readRoute());
    window.addEventListener("hashchange", update);
    return () => window.removeEventListener("hashchange", update);
  }, []);
  const show = useCallback((page: string, run: string | null) => {
    location.hash = `/${page}${run ? `/${run}` : ""}`;
    window.scrollTo(0, 0);
  }, []);
  const { page, run } = route;

  return (
    <LabProvider capabilities={capabilities} selected={run} open={(id) => show(page, id)}>
      <Header page={page} go={(next) => show(next, run)} />
      <main className="mx-auto min-h-[70dvh] max-w-[1500px] px-4 py-8 sm:px-6">
        {page === "compare" && <ComparePage />}
        {page === "flow" && <FlowPage />}
        {page === "storage" && <StoragePage />}
        {page === "run" && <RunPage show={show} />}
        {page === "faults" && <FaultPage />}
        {page === "history" && <HistoryPage show={show} />}
      </main>
      {WITH_TIMELINE.has(page) && <Transport />}
    </LabProvider>
  );
}
