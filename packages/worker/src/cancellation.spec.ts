/**
 * Coverage for the typed cancellation-scope helpers
 * ({@link cancellableScope}, {@link nonCancellableScope}).
 *
 * Mocks `@temporalio/workflow` so the helpers can be exercised outside a
 * real workflow context. Asserts that:
 * - successful resolution surfaces as Either.right,
 * - cancellation surfaces as Either.left(WorkflowCancelledError)
 *   (matched via the mocked `isCancellation` predicate),
 * - non-cancellation errors surface as Either.left(WorkflowScopeError)
 *   with the original error preserved on `cause`,
 * - synchronous throws thrown before the first `await` of the work
 *   function are caught and routed through the same `WorkflowScopeError`
 *   channel rather than escaping as an unhandled rejection,
 * - the helpers route through `CancellationScope.cancellable` /
 *   `CancellationScope.nonCancellable` respectively.
 *
 * Closes #183.
 */
import { describe, expect, it, vi } from "vitest";
import { Effect, Either, Schema } from "effect";
import { defineContract, defineWorkflow } from "@temporal-contract/contract";

const ss = Schema.standardSchemaV1;

const CANCEL_MARKER = "__CANCEL__";

// `declareWorkflow` calls `workflowInfo()` while building the context, so the
// wiring test below needs it stubbed alongside the cancellation primitives.
vi.mock("@temporalio/workflow", () => ({
  CancellationScope: {
    cancellable: vi.fn(<T>(fn: () => Promise<T>): Promise<T> => fn()),
    nonCancellable: vi.fn(<T>(fn: () => Promise<T>): Promise<T> => fn()),
  },
  isCancellation: (err: unknown) => err instanceof Error && err.message === CANCEL_MARKER,
  workflowInfo: () => ({ workflowId: "test-wf", runId: "test-run" }),
}));

const { CancellationScope } = await import("@temporalio/workflow");
const { cancellableScope, nonCancellableScope } = await import("./cancellation.js");
const { declareWorkflow } = await import("./workflow.js");
const { WorkflowCancelledError, WorkflowScopeError } = await import("./errors.js");

async function runEither<T, E>(effect: Effect.Effect<T, E>): Promise<Either.Either<T, E>> {
  return Effect.runPromise(Effect.either(effect));
}

describe("cancellableScope", () => {
  it("returns Either.right with the resolved value on success", async () => {
    const result = await runEither(cancellableScope(async () => 42));
    expect(Either.isRight(result)).toBe(true);
    if (Either.isRight(result)) {
      expect(result.right).toBe(42);
    }
  });

  it("routes the function through CancellationScope.cancellable", async () => {
    vi.mocked(CancellationScope.cancellable).mockClear();
    await runEither(cancellableScope(async () => "ok"));
    expect(CancellationScope.cancellable).toHaveBeenCalledTimes(1);
  });

  it("returns Either.left(WorkflowCancelledError) when cancellation is raised", async () => {
    const result = await runEither(
      cancellableScope(async () => {
        throw new Error(CANCEL_MARKER);
      }),
    );
    expect(Either.isLeft(result)).toBe(true);
    if (Either.isLeft(result)) {
      expect(result.left).toBeInstanceOf(WorkflowCancelledError);
      // Cause is preserved so debug tooling can see the underlying failure.
      expect((result.left.cause as Error).message).toBe(CANCEL_MARKER);
    }
  });

  it("returns Either.left(WorkflowScopeError) when a non-cancellation error is thrown", async () => {
    const original = new Error("activity exploded");
    const result = await runEither(
      cancellableScope(async () => {
        throw original;
      }),
    );
    expect(Either.isLeft(result)).toBe(true);
    if (Either.isLeft(result)) {
      expect(result.left).toBeInstanceOf(WorkflowScopeError);
      expect(result.left).not.toBeInstanceOf(WorkflowCancelledError);
      expect(result.left.cause).toBe(original);
    }
  });

  it("catches synchronous throws from the work body as Either.left(WorkflowScopeError)", async () => {
    const original = new Error("sync explosion");
    const result = await runEither(
      cancellableScope(() => {
        throw original;
      }),
    );
    expect(Either.isLeft(result)).toBe(true);
    if (Either.isLeft(result)) {
      expect(result.left).toBeInstanceOf(WorkflowScopeError);
      expect(result.left.cause).toBe(original);
    }
  });
});

describe("nonCancellableScope", () => {
  it("returns Either.right with the resolved value on success", async () => {
    const result = await runEither(nonCancellableScope(async () => "released"));
    expect(Either.isRight(result)).toBe(true);
    if (Either.isRight(result)) {
      expect(result.right).toBe("released");
    }
  });

  it("routes the function through CancellationScope.nonCancellable", async () => {
    vi.mocked(CancellationScope.nonCancellable).mockClear();
    await runEither(nonCancellableScope(async () => undefined));
    expect(CancellationScope.nonCancellable).toHaveBeenCalledTimes(1);
  });

  it("still folds an internally-raised cancellation into Either.left", async () => {
    const result = await runEither(
      nonCancellableScope(async () => {
        throw new Error(CANCEL_MARKER);
      }),
    );
    expect(Either.isLeft(result)).toBe(true);
    if (Either.isLeft(result)) {
      expect(result.left).toBeInstanceOf(WorkflowCancelledError);
    }
  });

  it("returns Either.left(WorkflowScopeError) when a non-cancellation error is thrown", async () => {
    const original = new Error("cleanup failure");
    const result = await runEither(
      nonCancellableScope(async () => {
        throw original;
      }),
    );
    expect(Either.isLeft(result)).toBe(true);
    if (Either.isLeft(result)) {
      expect(result.left).toBeInstanceOf(WorkflowScopeError);
      expect(result.left).not.toBeInstanceOf(WorkflowCancelledError);
      expect(result.left.cause).toBe(original);
    }
  });

  it("catches synchronous throws from the work body as Either.left(WorkflowScopeError)", async () => {
    const original = new Error("sync cleanup explosion");
    const result = await runEither(
      nonCancellableScope(() => {
        throw original;
      }),
    );
    expect(Either.isLeft(result)).toBe(true);
    if (Either.isLeft(result)) {
      expect(result.left).toBeInstanceOf(WorkflowScopeError);
      expect(result.left.cause).toBe(original);
    }
  });
});

describe("scope helpers accept synchronous callbacks", () => {
  it("cancellableScope wraps a sync return as Either.right", async () => {
    const result = await runEither(cancellableScope(() => "sync-ok"));
    expect(Either.isRight(result)).toBe(true);
    if (Either.isRight(result)) {
      expect(result.right).toBe("sync-ok");
    }
  });

  it("nonCancellableScope wraps a sync return as Either.right", async () => {
    const result = await runEither(nonCancellableScope(() => 7));
    expect(Either.isRight(result)).toBe(true);
    if (Either.isRight(result)) {
      expect(result.right).toBe(7);
    }
  });
});

describe("declareWorkflow context wiring", () => {
  const wiringContract = defineContract({
    taskQueue: "wiring-q",
    workflows: {
      probe: defineWorkflow({
        input: ss(Schema.Struct({ x: Schema.String })),
        output: ss(Schema.Struct({ ok: Schema.Boolean })),
      }),
    },
  });

  it("mounts cancellableScope and nonCancellableScope on the context passed to the implementation", async () => {
    let captured: unknown;
    const handler = declareWorkflow({
      workflowName: "probe",
      contract: wiringContract,
      activityOptions: {},
      implementation: async (context) => {
        captured = context;
        return { ok: true };
      },
    });

    await handler({ x: "value" });

    expect(captured).toBeDefined();
    const ctx = captured as {
      cancellableScope?: typeof cancellableScope;
      nonCancellableScope?: typeof nonCancellableScope;
    };
    expect(ctx.cancellableScope).toBe(cancellableScope);
    expect(ctx.nonCancellableScope).toBe(nonCancellableScope);
  });
});
