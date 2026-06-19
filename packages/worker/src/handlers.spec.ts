/**
 * Coverage for the hoisted signal/query/update bind helpers
 * (`bindSignalHandler`, `bindQueryHandler`, `bindUpdateHandler`).
 *
 * Mocks `@temporalio/workflow`'s `defineSignal/Query/Update` and
 * `setHandler` so the helpers are exercisable outside a real workflow
 * context. Asserts that:
 *
 * - missing-block runtime guards fire with a clear error,
 * - unknown-name runtime guards fire with a clear error,
 * - validation failures throw the right typed error class,
 * - the handler receives the *validated* (parsed) input,
 * - query's sync-only validation guard rejects async-validating schemas,
 * - update's output is validated against the contract before resolving.
 *
 * Closes #185.
 */
import { describe, expect, it, vi } from "vitest";
import { Schema } from "effect";
import { defineWorkflow } from "@temporal-contract/contract";

const ss = Schema.standardSchemaV1;

const captured: Array<{
  kind: string;
  name: string;
  impl: (...args: unknown[]) => unknown;
  validator?: (...args: unknown[]) => void;
}> = [];

vi.mock("@temporalio/workflow", () => ({
  defineSignal: vi.fn((name: string) => ({ kind: "signal", name }) as const),
  defineQuery: vi.fn((name: string) => ({ kind: "query", name }) as const),
  defineUpdate: vi.fn((name: string) => ({ kind: "update", name }) as const),
  setHandler: vi.fn(
    (
      handle: { kind: string; name: string },
      impl: (...args: unknown[]) => unknown,
      options?: { validator?: (...args: unknown[]) => void },
    ) => {
      captured.push({
        kind: handle.kind,
        name: handle.name,
        impl,
        ...(options?.validator ? { validator: options.validator } : {}),
      });
    },
  ),
}));

const { bindSignalHandler, bindQueryHandler, bindUpdateHandler } = await import("./handlers.js");
const {
  QueryInputValidationError,
  QueryOutputValidationError,
  SignalInputValidationError,
  UpdateInputValidationError,
  UpdateOutputValidationError,
} = await import("./errors.js");

// Schema library used as a stand-in for an async-only validator. Each
// validate() call returns a Promise rather than the parsed value — used
// to verify the query helper trips the sync-only guard rather than
// silently breaking Temporal's query semantics.
const asyncStringSchema = {
  "~standard": {
    version: 1 as const,
    vendor: "test-async",
    validate: (input: unknown) => Promise.resolve({ value: input, issues: undefined }),
  },
};

const workflow = defineWorkflow({
  input: ss(Schema.Struct({ id: Schema.String })),
  output: ss(Schema.Struct({})),
  signals: {
    cancel: { input: ss(Schema.Tuple(Schema.Struct({ reason: Schema.String }))) },
  },
  queries: {
    progress: { input: ss(Schema.Tuple()), output: ss(Schema.Number) },
  },
  updates: {
    bumpAttempt: {
      input: ss(Schema.Tuple(Schema.Number)),
      output: ss(Schema.Struct({ attempt: Schema.Number })),
    },
  },
});

describe("bindSignalHandler", () => {
  it("validates the payload and forwards the parsed value to the handler", async () => {
    captured.length = 0;
    const handler = vi.fn();
    bindSignalHandler(workflow, "probe", "cancel", handler as never);

    const entry = captured.find((c) => c.kind === "signal" && c.name === "cancel");
    expect(entry).toBeDefined();
    await entry!.impl([{ reason: "user requested" }]);

    expect(handler).toHaveBeenCalledWith([{ reason: "user requested" }]);
  });

  it("throws SignalInputValidationError when the payload doesn't match the contract", async () => {
    captured.length = 0;
    bindSignalHandler(workflow, "probe", "cancel", vi.fn() as never);
    const entry = captured.find((c) => c.kind === "signal" && c.name === "cancel")!;
    await expect(entry.impl([{ wrongField: 1 }])).rejects.toBeInstanceOf(
      SignalInputValidationError,
    );
  });

  it("throws a clear error when the workflow has no signals block", () => {
    const noSignals = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
    });
    expect(() => bindSignalHandler(noSignals, "probe", "cancel", vi.fn() as never)).toThrow(
      /workflow "probe" has no signals/,
    );
  });

  it("throws a clear error when the signal name isn't declared", () => {
    expect(() => bindSignalHandler(workflow, "probe", "nope", vi.fn() as never)).toThrow(
      /Signal "nope" not found/,
    );
  });
});

describe("bindQueryHandler", () => {
  it("validates input + output synchronously and returns the parsed result", () => {
    captured.length = 0;
    const handler = vi.fn().mockReturnValue(42);
    bindQueryHandler(workflow, "probe", "progress", handler as never);

    const entry = captured.find((c) => c.kind === "query" && c.name === "progress")!;
    const result = entry.impl([]);
    expect(handler).toHaveBeenCalledWith([]);
    expect(result).toBe(42);
  });

  it("throws QueryInputValidationError on bad input", () => {
    captured.length = 0;
    bindQueryHandler(workflow, "probe", "progress", vi.fn().mockReturnValue(0) as never);
    const entry = captured.find((c) => c.kind === "query" && c.name === "progress")!;
    expect(() => entry.impl(["bad"])).toThrow(QueryInputValidationError);
  });

  it("throws QueryOutputValidationError when handler returns a value the contract rejects", () => {
    captured.length = 0;
    bindQueryHandler(
      workflow,
      "probe",
      "progress",
      vi.fn().mockReturnValue("not a number") as never,
    );
    const entry = captured.find((c) => c.kind === "query" && c.name === "progress")!;
    expect(() => entry.impl([])).toThrow(QueryOutputValidationError);
  });

  it("throws a clear error when input validation is async (Temporal queries must be sync)", () => {
    captured.length = 0;
    const wfWithAsyncQuery = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      queries: {
        progress: { input: asyncStringSchema, output: ss(Schema.Number) },
      },
    });
    bindQueryHandler(wfWithAsyncQuery, "probe", "progress", vi.fn().mockReturnValue(1) as never);
    const entry = captured.find((c) => c.kind === "query" && c.name === "progress")!;
    expect(() => entry.impl(["x"])).toThrow(/validation must be synchronous/);
  });

  it("throws a clear error when output validation is async", () => {
    captured.length = 0;
    const wfWithAsyncOutput = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      queries: {
        progress: { input: ss(Schema.Tuple()), output: asyncStringSchema },
      },
    });
    bindQueryHandler(wfWithAsyncOutput, "probe", "progress", vi.fn().mockReturnValue("x") as never);
    const entry = captured.find((c) => c.kind === "query" && c.name === "progress")!;
    expect(() => entry.impl([])).toThrow(/output validation must be synchronous/);
  });

  it("throws a clear error when the workflow has no queries block", () => {
    const noQueries = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
    });
    expect(() => bindQueryHandler(noQueries, "probe", "progress", vi.fn() as never)).toThrow(
      /workflow "probe" has no queries/,
    );
  });
});

describe("bindUpdateHandler", () => {
  it("validates input + output and forwards the parsed input to the handler", async () => {
    captured.length = 0;
    const handler = vi.fn(async () => ({ attempt: 3 }));
    bindUpdateHandler(workflow, "probe", "bumpAttempt", handler as never);

    const entry = captured.find((c) => c.kind === "update" && c.name === "bumpAttempt")!;
    const result = await entry.impl([7]);
    expect(handler).toHaveBeenCalledWith([7]);
    expect(result).toEqual({ attempt: 3 });
  });

  it("registers a synchronous validator alongside the handler (admission-time rejection)", () => {
    captured.length = 0;
    bindUpdateHandler(workflow, "probe", "bumpAttempt", (async () => ({ attempt: 0 })) as never);
    const entry = captured.find((c) => c.kind === "update" && c.name === "bumpAttempt")!;
    expect(entry.validator).toBeTypeOf("function");
  });

  it("validator throws UpdateInputValidationError on bad input (rejected at admission)", () => {
    captured.length = 0;
    bindUpdateHandler(workflow, "probe", "bumpAttempt", (async () => ({ attempt: 0 })) as never);
    const entry = captured.find((c) => c.kind === "update" && c.name === "bumpAttempt")!;
    expect(() => entry.validator!(["not a number"])).toThrow(UpdateInputValidationError);
  });

  it("validator accepts well-formed input without throwing", () => {
    captured.length = 0;
    bindUpdateHandler(workflow, "probe", "bumpAttempt", (async () => ({ attempt: 3 })) as never);
    const entry = captured.find((c) => c.kind === "update" && c.name === "bumpAttempt")!;
    expect(() => entry.validator!([7])).not.toThrow();
  });

  it("validator throws a clear error when the input schema is async (Temporal validators must be sync)", () => {
    captured.length = 0;
    const wfWithAsyncUpdate = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      updates: {
        bumpAttempt: {
          input: asyncStringSchema,
          output: ss(Schema.Struct({ attempt: Schema.Number })),
        },
      },
    });
    bindUpdateHandler(wfWithAsyncUpdate, "probe", "bumpAttempt", (async () => ({
      attempt: 1,
    })) as never);
    const entry = captured.find((c) => c.kind === "update" && c.name === "bumpAttempt")!;
    expect(() => entry.validator!(["x"])).toThrow(/input validation must be synchronous/);
  });

  it("handler runs and returns parsed output when input is valid", async () => {
    captured.length = 0;
    const handler = vi.fn(async () => ({ attempt: 9 }));
    bindUpdateHandler(workflow, "probe", "bumpAttempt", handler as never);
    const entry = captured.find((c) => c.kind === "update" && c.name === "bumpAttempt")!;
    expect(() => entry.validator!([9])).not.toThrow();
    const result = await entry.impl([9]);
    expect(handler).toHaveBeenCalledWith([9]);
    expect(result).toEqual({ attempt: 9 });
  });

  it("throws UpdateOutputValidationError when the handler returns the wrong shape", async () => {
    captured.length = 0;
    bindUpdateHandler(workflow, "probe", "bumpAttempt", (async () => ({ wrongKey: 1 })) as never);
    const entry = captured.find((c) => c.kind === "update" && c.name === "bumpAttempt")!;
    await expect(entry.impl([1])).rejects.toBeInstanceOf(UpdateOutputValidationError);
  });

  it("throws a clear error when the workflow has no updates block", () => {
    const noUpdates = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
    });
    expect(() => bindUpdateHandler(noUpdates, "probe", "bumpAttempt", vi.fn() as never)).toThrow(
      /workflow "probe" has no updates/,
    );
  });
});
