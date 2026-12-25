/** A generation must be preserved until its Workspace owner can save it. */
export class ComputerUnresponsiveError extends Error {
  readonly code = "computer_unresponsive";
  override readonly name = "ComputerUnresponsiveError";

  constructor(
    readonly runtimeId: string,
    cause: unknown,
    message = "The running Computer stopped responding. Try again or ask the owner to restart it. Restart is refused if its Workspace cannot be saved.",
  ) {
    super(message, { cause });
  }
}

/** celld's own refusal of a container feature; trying again cannot help. */
export function refusedByHost(cause: unknown): boolean {
  return cause instanceof Error && cause.message.includes("is not implemented in celld");
}

/** The host cannot run a Computer at all: celld has no outbound interception. */
export class ComputersUnavailableError extends Error {
  override readonly name = "ComputersUnavailableError";

  constructor(cause: unknown) {
    super("Computers are not available on this self-hosted setup.", { cause });
  }
}
