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
