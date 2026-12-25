import { type FormEvent, useState } from "react";
import { api } from "@/api/client";
import { Button, Notice } from "./ui";

export function SignIn({ done }: { done: () => void }) {
  const [code, setCode] = useState("");
  const [error, setError] = useState<string | null>(null);
  const submit = async (event: FormEvent) => {
    event.preventDefault();
    try {
      await api.signIn(code.trim());
      done();
    } catch (e) {
      setError((e as Error).message);
    }
  };
  return (
    <main className="grid min-h-dvh place-items-center p-6">
      <form onSubmit={submit} className="w-full max-w-sm space-y-4">
        <h1 className="text-2xl font-semibold">BrokerBench</h1>
        <label className="block text-sm">Access code
          <input className="field mt-1" type="password" autoComplete="current-password" value={code} onChange={(e) => setCode(e.target.value)} required />
        </label>
        <p className="text-sm text-muted">Run <code className="font-mono">scripts/lab.sh url</code> on the server to get a link that signs you in.</p>
        {error && <Notice tone="bad">{error}</Notice>}
        <Button type="submit" look="primary" className="w-full">Open dashboard</Button>
      </form>
    </main>
  );
}
