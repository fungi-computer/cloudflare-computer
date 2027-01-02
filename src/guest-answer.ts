import { waitForSync } from "@cloudflare/computer-rpc/driver";

/**
 * The host owns protocol-answer deadlines and their public failure.
 * A deadline aborts the supplied signal before refusing the wait.
 */
export interface AnswerWithin {
  <T>(
    limit: {
      service: string;
      ms: number;
      signal?: AbortSignal | undefined;
      note?: string;
    },
    call: (signal: AbortSignal) => Promise<T>,
  ): Promise<T>;
}

export interface GuestAnswer {
  <T>(
    call: (signal: AbortSignal) => Promise<T>,
    signal?: AbortSignal,
    ms?: number,
    releaseLate?: (value: T) => void,
  ): Promise<T>;
  timedOut(error: unknown): boolean;
}

/**
 * Protocol answers are not transfers. The existing deadline owner ends our
 * wait even when a frozen peer ignores cancellation; sync's progress watchdog
 * still owns transfers and must not be replaced with this fixed limit.
 */
export function guestAnswers(answerWithin?: AnswerWithin): GuestAnswer {
  // Preserve the host's error unchanged without importing its error class.
  // Classification is local to this boundary and cannot retain dead errors.
  const timeouts = new WeakSet<Error>();
  async function answerGuest<T>(
    call: (signal: AbortSignal) => Promise<T>,
    signal?: AbortSignal,
    ms = 30_000,
    releaseLate?: (value: T) => void,
  ): Promise<T> {
    if (answerWithin === undefined) {
      throw new Error("Protocol work requires the host's answerWithin deadline owner.");
    }
    let bounded: AbortSignal | undefined;
    try {
      return await answerWithin(
        {
          service: "Your Computer",
          ms,
          signal,
          note: "Your Computer does not answer. Saved files are safe; unsaved changes have not been discarded.",
        },
        (owned) => {
          bounded = owned;
          return waitForSync(call(owned), owned, releaseLate);
        },
      );
    } catch (error) {
      if (error instanceof Error && bounded?.aborted && !signal?.aborted) {
        timeouts.add(error);
      }
      throw error;
    }
  }
  return Object.assign(answerGuest, {
    timedOut: (error: unknown) => error instanceof Error && timeouts.has(error),
  });
}
