// Startup readiness over the daemon's existing GET health endpoint.
// ctx.container.running means the runtime is attached, not that computerd
// is listening. Callers own retries and backoff; this helper makes one probe.
//
// Consume the response before reusing its port: an empty first response
// breaks pooled local container tunnels (cloudflare/workerd#7597).

import type { IWorkspaceContainerAPI } from "./container-host.js";
import { guestAnswers, type AnswerWithin } from "../../guest-answer.js";

export interface ComputerdHealthProbeOptions {
  answerWithin: AnswerWithin;
  // TCP port computerd listens on inside the container.
  port: number;
  // Path to probe. Defaults to /health at the call site; required
  // here so both callers thread the same value.
  path: string;
  // Per-probe timeout. The helper aborts the request when it
  // elapses; the host's fetchPort surfaces that as a rejection.
  timeoutMs: number;
}

export async function probeComputerdHealth(
  host: IWorkspaceContainerAPI,
  options: ComputerdHealthProbeOptions,
): Promise<void> {
  const answerGuest = guestAnswers(options.answerWithin);
  await answerGuest(async (signal) => {
    const res = await host.fetchPort(options.port, `http://container${options.path}`, {
      method: "GET",
      signal,
    });
    // EOF belongs to the same probe budget, including non-cooperative hosts.
    await res.arrayBuffer();
    if (!res.ok) throw new Error(`computerd health returned ${res.status}`);
  }, undefined, options.timeoutMs);
}
