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
 * Test contract for integration tests
 * This contract exercises various worker features
 */
export const testContract = defineContract({
  taskQueue: "test-worker-queue",
  workflows: {
    // Simple workflow for basic testing
    simpleWorkflow: defineWorkflow({
      input: ss(Schema.Struct({ value: Schema.String })),
      output: ss(Schema.Struct({ result: Schema.String })),
    }),

    // Workflow with its own activities
    workflowWithActivities: defineWorkflow({
      input: ss(
        Schema.Struct({
          orderId: Schema.String,
          amount: Schema.Number,
        }),
      ),
      output: ss(
        Schema.Union(
          Schema.Struct({
            orderId: Schema.String,
            status: Schema.Literal("success"),
            transactionId: Schema.String,
          }),
          Schema.Struct({
            orderId: Schema.String,
            status: Schema.Literal("failed"),
            reason: Schema.String,
          }),
        ),
      ),
      activities: {
        processPayment: defineActivity({
          input: ss(Schema.Struct({ amount: Schema.Number })),
          output: ss(
            Schema.Struct({
              transactionId: Schema.String,
              success: Schema.Boolean,
            }),
          ),
        }),
        validateOrder: defineActivity({
          input: ss(Schema.Struct({ orderId: Schema.String })),
          output: ss(Schema.Struct({ valid: Schema.Boolean })),
        }),
      },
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

    // Parent workflow that starts child workflows
    parentWorkflow: defineWorkflow({
      input: ss(Schema.Struct({ count: Schema.Number })),
      output: ss(Schema.Struct({ results: Schema.Array(Schema.String) })),
    }),

    // Child workflow to be called from parent
    childWorkflow: defineWorkflow({
      input: ss(Schema.Struct({ id: Schema.Number })),
      output: ss(Schema.Struct({ message: Schema.String })),
    }),

    // Workflow that calls a failable activity for error handling tests
    workflowWithFailableActivity: defineWorkflow({
      input: ss(Schema.Struct({ shouldFail: Schema.Boolean })),
      output: ss(Schema.Struct({ success: Schema.Boolean })),
    }),
  },
  activities: {
    // Global activity available to all workflows
    logMessage: defineActivity({
      input: ss(Schema.Struct({ message: Schema.String })),
      output: ss(Schema.Struct({})),
    }),

    // Activity that can fail
    failableActivity: defineActivity({
      input: ss(Schema.Struct({ shouldFail: Schema.Boolean })),
      output: ss(Schema.Struct({ success: Schema.Boolean })),
    }),
  },
});
