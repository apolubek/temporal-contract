/**
 * Type-level tests. Failures here surface as `tsc --noEmit` errors, not as
 * runtime failures, so these guard the type machinery against regression.
 *
 * Vitest's `expectTypeOf` is a value at runtime but its assertion is purely
 * compile-time; we still wrap each one in `it(...)` so the type-checker visits
 * this file under the unit project.
 */
import { describe, expectTypeOf, it } from "vitest";
import { Schema } from "effect";
import {
  defineContract,
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
} from "./builder.js";
import type {
  InferActivityNames,
  InferContractWorkflows,
  InferWorkflowNames,
  QueryNamesOf,
  SearchAttributeKindToType,
  SignalNamesOf,
  UpdateNamesOf,
} from "./types.js";

// Wrap Effect schemas to satisfy StandardSchemaV1 (adds `~standard` property).
const ss = Schema.standardSchemaV1;

const contract = defineContract({
  taskQueue: "orders",
  workflows: {
    processOrder: {
      input: ss(Schema.Struct({ orderId: Schema.String })),
      output: ss(Schema.Struct({ success: Schema.Boolean })),
    },
    sendNotification: {
      input: ss(Schema.Struct({ userId: Schema.String })),
      output: ss(Schema.Void),
    },
  },
  activities: {
    log: {
      input: ss(Schema.Struct({ message: Schema.String })),
      output: ss(Schema.Void),
    },
    sendEmail: {
      input: ss(Schema.Struct({ to: Schema.String })),
      output: ss(Schema.Struct({ messageId: Schema.String })),
    },
  },
});

describe("contract inference utilities", () => {
  it("InferWorkflowNames yields a union of workflow keys", () => {
    expectTypeOf<InferWorkflowNames<typeof contract>>().toEqualTypeOf<
      "processOrder" | "sendNotification"
    >();
  });

  it("InferActivityNames yields a union of global activity keys", () => {
    expectTypeOf<InferActivityNames<typeof contract>>().toEqualTypeOf<"log" | "sendEmail">();
  });

  it("InferActivityNames is never when no global activities exist", () => {
    const noActivities = defineContract({
      taskQueue: "q",
      workflows: {
        wf: {
          input: ss(Schema.Struct({})),
          output: ss(Schema.Struct({})),
        },
      },
    });
    expectTypeOf<InferActivityNames<typeof noActivities>>().toEqualTypeOf<never>();
  });

  it("InferContractWorkflows preserves workflow definitions", () => {
    type Workflows = InferContractWorkflows<typeof contract>;
    expectTypeOf<keyof Workflows>().toEqualTypeOf<"processOrder" | "sendNotification">();
    expectTypeOf<Workflows["processOrder"]["input"]>().toEqualTypeOf<
      (typeof contract)["workflows"]["processOrder"]["input"]
    >();
  });

  it("defineActivity preserves schema type", () => {
    const charge = defineActivity({
      input: ss(Schema.Struct({ amount: Schema.Number })),
      output: ss(Schema.Struct({ transactionId: Schema.String })),
    });
    // Verify the input is a StandardSchemaV1 (has ~standard property)
    expectTypeOf<(typeof charge.input)["~standard"]>().not.toBeNever();
  });

  it("SearchAttributeKindToType maps each kind to the expected TS type", () => {
    expectTypeOf<SearchAttributeKindToType<"TEXT">>().toEqualTypeOf<string>();
    expectTypeOf<SearchAttributeKindToType<"KEYWORD">>().toEqualTypeOf<string>();
    expectTypeOf<SearchAttributeKindToType<"INT">>().toEqualTypeOf<number>();
    expectTypeOf<SearchAttributeKindToType<"DOUBLE">>().toEqualTypeOf<number>();
    expectTypeOf<SearchAttributeKindToType<"BOOL">>().toEqualTypeOf<boolean>();
    expectTypeOf<SearchAttributeKindToType<"DATETIME">>().toEqualTypeOf<Date>();
    expectTypeOf<SearchAttributeKindToType<"KEYWORD_LIST">>().toEqualTypeOf<string[]>();
  });
});

describe("WorkflowDefinition generic preservation (audit fix #2)", () => {
  it("defineWorkflow preserves the input/output schema types", () => {
    const wf = defineWorkflow({
      input: ss(Schema.Struct({ a: Schema.String })),
      output: ss(Schema.String),
    });

    // After ss(), schemas have ~standard property (StandardSchemaV1 compliant)
    expectTypeOf<(typeof wf.input)["~standard"]>().not.toBeNever();
    expectTypeOf<(typeof wf.output)["~standard"]>().not.toBeNever();
  });

  it("a workflow's `args` infers to its input schema (not unknown) inside a contract", () => {
    const contract = defineContract({
      taskQueue: "q",
      workflows: {
        p: defineWorkflow({
          input: ss(Schema.Struct({ a: Schema.String })),
          output: ss(Schema.String),
        }),
      },
    });

    // The decoded output type (A) of the wrapped schema
    type WorkflowInput =
      (typeof contract)["workflows"]["p"]["input"]["~standard"]["types"] extends infer T
        ? T extends { output: infer O }
          ? O
          : never
        : never;
    expectTypeOf<WorkflowInput>().toEqualTypeOf<{ readonly a: string }>();
  });
});

describe("Signal/query/update name helpers (audit fix #3)", () => {
  const contractWithSignal = defineContract({
    taskQueue: "q",
    workflows: {
      hasSignal: defineWorkflow({
        input: ss(Schema.Struct({})),
        output: ss(Schema.Struct({})),
        signals: {
          cancel: defineSignal({ input: ss(Schema.Struct({ reason: Schema.String })) }),
        },
      }),
    },
  });

  const contractNoInteractions = defineContract({
    taskQueue: "q",
    workflows: {
      bare: defineWorkflow({
        input: ss(Schema.Struct({})),
        output: ss(Schema.Struct({})),
      }),
    },
  });

  it("SignalNamesOf yields the declared signal-name union", () => {
    type Names = SignalNamesOf<(typeof contractWithSignal)["workflows"]["hasSignal"]>;
    expectTypeOf<Names>().toEqualTypeOf<"cancel">();
  });

  it("SignalNamesOf is `never` when the workflow declares no signals", () => {
    type Names = SignalNamesOf<(typeof contractNoInteractions)["workflows"]["bare"]>;
    expectTypeOf<Names>().toEqualTypeOf<never>();
  });

  it("QueryNamesOf is `never` when the workflow declares no queries", () => {
    type Names = QueryNamesOf<(typeof contractNoInteractions)["workflows"]["bare"]>;
    expectTypeOf<Names>().toEqualTypeOf<never>();
  });

  it("UpdateNamesOf is `never` when the workflow declares no updates", () => {
    type Names = UpdateNamesOf<(typeof contractNoInteractions)["workflows"]["bare"]>;
    expectTypeOf<Names>().toEqualTypeOf<never>();
  });

  it("name helpers distribute over union workflow types (signals)", () => {
    const wfA = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      signals: {
        cancel: defineSignal({ input: ss(Schema.Struct({ reason: Schema.String })) }),
      },
    });
    const wfB = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      signals: {
        pause: defineSignal({ input: ss(Schema.Struct({})) }),
      },
    });

    type Union = typeof wfA | typeof wfB;
    type Names = SignalNamesOf<Union>;

    expectTypeOf<Names>().toEqualTypeOf<"cancel" | "pause">();
  });

  it("name helpers distribute over union workflow types (queries + updates)", () => {
    const wfA = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      queries: {
        getStatus: defineQuery({ input: ss(Schema.Struct({})), output: ss(Schema.String) }),
      },
      updates: {
        bump: defineUpdate({ input: ss(Schema.Struct({})), output: ss(Schema.Number) }),
      },
    });
    const wfB = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      queries: {
        getCount: defineQuery({ input: ss(Schema.Struct({})), output: ss(Schema.Number) }),
      },
      updates: {
        reset: defineUpdate({ input: ss(Schema.Struct({})), output: ss(Schema.Void) }),
      },
    });

    type Union = typeof wfA | typeof wfB;

    expectTypeOf<QueryNamesOf<Union>>().toEqualTypeOf<"getStatus" | "getCount">();
    expectTypeOf<UpdateNamesOf<Union>>().toEqualTypeOf<"bump" | "reset">();
  });

  it("QueryNamesOf yields the declared query-name union", () => {
    const wf = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      queries: {
        getStatus: defineQuery({ input: ss(Schema.Struct({})), output: ss(Schema.String) }),
      },
    });
    expectTypeOf<QueryNamesOf<typeof wf>>().toEqualTypeOf<"getStatus">();
  });

  it("UpdateNamesOf yields the declared update-name union", () => {
    const wf = defineWorkflow({
      input: ss(Schema.Struct({})),
      output: ss(Schema.Struct({})),
      updates: {
        bump: defineUpdate({ input: ss(Schema.Struct({})), output: ss(Schema.Number) }),
      },
    });
    expectTypeOf<UpdateNamesOf<typeof wf>>().toEqualTypeOf<"bump">();
  });
});
