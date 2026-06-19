import {
  defineActivity,
  defineContract,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
} from "@temporal-contract/contract";
import { Schema } from "effect";

const ss = Schema.standardSchemaV1;

/**
 * Test contract for client integration tests
 * This contract exercises various client features
 */
export const testContract = defineContract({
  taskQueue: "test-client-queue",
  workflows: {
    // Simple workflow for basic testing
    simpleWorkflow: defineWorkflow({
      input: ss(Schema.Struct({ value: Schema.String })),
      output: ss(Schema.Struct({ result: Schema.String })),
    }),

    // Workflow with signals, queries, and updates
    interactiveWorkflow: defineWorkflow({
      input: ss(Schema.Struct({ initialValue: Schema.Number })),
      output: ss(Schema.Struct({ finalValue: Schema.Number })),
      signals: {
        increment: defineSignal({
          input: ss(Schema.Struct({ amount: Schema.Number })),
        }),
      },
      queries: {
        getCurrentValue: defineQuery({
          input: ss(Schema.Struct({})),
          output: ss(Schema.Struct({ value: Schema.Number })),
        }),
      },
      updates: {
        multiply: defineUpdate({
          input: ss(Schema.Struct({ factor: Schema.Number })),
          output: ss(Schema.Struct({ newValue: Schema.Number })),
        }),
      },
    }),

    // Workflow with activities
    workflowWithActivity: defineWorkflow({
      input: ss(Schema.Struct({ message: Schema.String })),
      output: ss(Schema.Struct({ result: Schema.String })),
      activities: {
        processMessage: defineActivity({
          input: ss(Schema.Struct({ message: Schema.String })),
          output: ss(Schema.Struct({ processed: Schema.String })),
        }),
      },
    }),
  },
  activities: {
    // Global activity available to all workflows
    logMessage: defineActivity({
      input: ss(Schema.Struct({ message: Schema.String })),
      output: ss(Schema.Struct({})),
    }),
  },
});
