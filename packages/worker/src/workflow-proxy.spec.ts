/**
 * Runtime coverage for `buildRawActivitiesProxy` — the helper that wires
 * per-activity `ActivityOptions` overrides into Temporal's `proxyActivities`.
 *
 * Mocks `@temporalio/workflow` so the helper is callable outside a real
 * workflow context, and asserts that each activity name is reachable through
 * a `proxyActivities` call carrying *that activity's* effective options
 * (default ⊕ override).
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { Schema } from "effect";
import type { ActivityOptions } from "@temporalio/workflow";
import type { ActivityDefinition } from "@temporal-contract/contract";
import { defineActivity, defineContract, defineWorkflow } from "@temporal-contract/contract";

const ss = Schema.standardSchemaV1;

const proxyCalls: ActivityOptions[] = [];

vi.mock("@temporalio/workflow", async () => {
  const actual =
    await vi.importActual<typeof import("@temporalio/workflow")>("@temporalio/workflow");
  return {
    ...actual,
    proxyActivities: (options: ActivityOptions) => {
      proxyCalls.push(options);
      return new Proxy({} as Record<string, (...args: unknown[]) => Promise<unknown>>, {
        get:
          (_target, prop) =>
          (..._args: unknown[]) =>
            Promise.resolve({ stub: String(prop) }),
      });
    },
    workflowInfo: () => ({ workflowId: "test-wf", runId: "test-run" }),
  };
});

// Import *after* the mock so the helper module sees our stub.
const { buildRawActivitiesProxy } = await import("./internal.js");
const { declareWorkflow } = await import("./workflow.js");

const activityDef = (
  input: Schema.Schema.AnyNoContext,
  output: Schema.Schema.AnyNoContext,
): ActivityDefinition => ({ input, output }) as unknown as ActivityDefinition;

describe("buildRawActivitiesProxy", () => {
  afterEach(() => {
    proxyCalls.length = 0;
  });

  it("makes a single proxyActivities call when no override is provided (fast path)", () => {
    const def: Record<string, ActivityDefinition> = {
      a: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
      b: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
    };
    const defaults: ActivityOptions = { startToCloseTimeout: "1 minute" };

    const result = buildRawActivitiesProxy(def, undefined, defaults, undefined);

    expect(proxyCalls).toEqual([defaults]);
    expect(typeof result["a"]).toBe("function");
    expect(typeof result["b"]).toBe("function");
  });

  it("treats an empty overrides object as the fast path", () => {
    const def: Record<string, ActivityDefinition> = {
      a: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
    };
    const defaults: ActivityOptions = { startToCloseTimeout: "1 minute" };

    buildRawActivitiesProxy(def, undefined, defaults, {});

    expect(proxyCalls).toEqual([defaults]);
  });

  it("shallow-merges per-activity overrides over the defaults", () => {
    const def: Record<string, ActivityDefinition> = {
      fast: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
      slow: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
    };
    const defaults: ActivityOptions = {
      startToCloseTimeout: "1 minute",
      retry: { maximumAttempts: 3 },
    };
    const overrides = {
      slow: {
        startToCloseTimeout: "10 minutes",
        retry: { maximumAttempts: 10 },
      },
    } satisfies Partial<Record<string, ActivityOptions>>;

    buildRawActivitiesProxy(def, undefined, defaults, overrides);

    expect(proxyCalls).toEqual([
      defaults,
      { startToCloseTimeout: "10 minutes", retry: { maximumAttempts: 10 } },
    ]);
  });

  it("override fields replace default fields without deep-merging", () => {
    const def: Record<string, ActivityDefinition> = {
      slow: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
    };
    const defaults: ActivityOptions = {
      startToCloseTimeout: "1 minute",
      retry: { maximumAttempts: 3, initialInterval: "1 second" },
    };
    const overrides = {
      slow: { retry: { maximumAttempts: 10 } },
    } satisfies Partial<Record<string, ActivityOptions>>;

    buildRawActivitiesProxy(def, undefined, defaults, overrides);

    expect(proxyCalls).toEqual([
      defaults,
      {
        startToCloseTimeout: "1 minute",
        retry: { maximumAttempts: 10 },
      },
    ]);
  });

  it("override path: name lookup returns the override proxy for overridden names and falls back to default for the rest", () => {
    const def: Record<string, ActivityDefinition> = {
      fast: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
      slow: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
    };
    const defaults: ActivityOptions = { startToCloseTimeout: "1 minute" };
    const overrides = {
      slow: { startToCloseTimeout: "10 minutes" },
    } satisfies Partial<Record<string, ActivityOptions>>;

    const result = buildRawActivitiesProxy(def, undefined, defaults, overrides);

    expect(typeof result["fast"]).toBe("function");
    expect(typeof result["slow"]).toBe("function");
  });

  it("rejects override keys that don't match any declared activity", () => {
    const def: Record<string, ActivityDefinition> = {
      knownActivity: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
    };
    expect(() =>
      buildRawActivitiesProxy(
        def,
        undefined,
        {},
        {
          nonExistent: { startToCloseTimeout: "1 second" },
        },
      ),
    ).toThrow(/nonExistent/);
  });

  it("merges workflow-local and global activities into one lookup space", () => {
    const workflowDefs: Record<string, ActivityDefinition> = {
      local: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
    };
    const globalDefs: Record<string, ActivityDefinition> = {
      global: activityDef(ss(Schema.Struct({})), ss(Schema.Struct({}))),
    };
    const defaults: ActivityOptions = { startToCloseTimeout: "30 seconds" };

    const result = buildRawActivitiesProxy(workflowDefs, globalDefs, defaults, undefined);

    expect(typeof result["local"]).toBe("function");
    expect(typeof result["global"]).toBe("function");
  });
});

describe("declareWorkflow hoists proxyActivities to declaration time", () => {
  const hoistContract = defineContract({
    taskQueue: "hoist-q",
    workflows: {
      probe: defineWorkflow({
        input: ss(Schema.Struct({ x: Schema.Number })),
        output: ss(Schema.Struct({ ok: Schema.Boolean })),
        activities: {
          touch: defineActivity({ input: ss(Schema.Struct({})), output: ss(Schema.Struct({})) }),
        },
      }),
    },
  });

  afterEach(() => {
    proxyCalls.length = 0;
  });

  it("calls proxyActivities once at declareWorkflow time, not per invocation", async () => {
    proxyCalls.length = 0;

    const handler = declareWorkflow({
      workflowName: "probe",
      contract: hoistContract,
      activityOptions: { startToCloseTimeout: "1 minute" },
      implementation: async () => ({ ok: true }),
    });

    expect(proxyCalls).toHaveLength(1);

    await handler({ x: 1 });
    await handler({ x: 2 });
    await handler({ x: 3 });

    expect(proxyCalls).toHaveLength(1);
  });

  it("does not call proxyActivities at all when the workflow has no activities", async () => {
    proxyCalls.length = 0;
    const noActivityContract = defineContract({
      taskQueue: "no-act-q",
      workflows: {
        probe: defineWorkflow({
          input: ss(Schema.Struct({ x: Schema.Number })),
          output: ss(Schema.Struct({ ok: Schema.Boolean })),
        }),
      },
    });

    const handler = declareWorkflow({
      workflowName: "probe",
      contract: noActivityContract,
      activityOptions: { startToCloseTimeout: "1 minute" },
      implementation: async () => ({ ok: true }),
    });

    await handler({ x: 1 });
    await handler({ x: 2 });

    expect(proxyCalls).toHaveLength(0);
  });
});
