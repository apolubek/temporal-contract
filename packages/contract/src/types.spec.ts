import { describe, expect, it } from "vitest";
import { Schema } from "effect";
import type {
  ActivityDefinition,
  AnyWorkflowDefinition,
  ContractDefinition,
  QueryDefinition,
  SignalDefinition,
  UpdateDefinition,
  InferWorkflowNames,
  InferActivityNames,
  InferContractWorkflows,
} from "./types.js";

const ss = Schema.standardSchemaV1;

describe("Core Types", () => {
  describe("ActivityDefinition", () => {
    it("should correctly define an activity", () => {
      const activityDef: ActivityDefinition = {
        input: ss(Schema.Struct({ orderId: Schema.String })),
        output: ss(Schema.Struct({ success: Schema.Boolean })),
      };

      expect(activityDef).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
        }),
      );
    });
  });

  describe("SignalDefinition", () => {
    it("should correctly define a signal", () => {
      const signalDef: SignalDefinition = {
        input: ss(Schema.Struct({ reason: Schema.String })),
      };

      expect(signalDef).toEqual(
        expect.objectContaining({
          input: expect.anything(),
        }),
      );
    });
  });

  describe("QueryDefinition", () => {
    it("should correctly define a query", () => {
      const queryDef: QueryDefinition = {
        input: ss(Schema.Struct({ detailed: Schema.Boolean })),
        output: ss(Schema.Struct({ status: Schema.String })),
      };

      expect(queryDef).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
        }),
      );
    });
  });

  describe("UpdateDefinition", () => {
    it("should correctly define an update", () => {
      const updateDef: UpdateDefinition = {
        input: ss(Schema.Struct({ newValue: Schema.Number })),
        output: ss(Schema.Struct({ updated: Schema.Boolean })),
      };

      expect(updateDef).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
        }),
      );
    });
  });

  describe("WorkflowDefinition", () => {
    it("should correctly define a workflow with activities", () => {
      const workflowDef: AnyWorkflowDefinition = {
        input: ss(Schema.Struct({ orderId: Schema.String })),
        output: ss(Schema.Struct({ success: Schema.Boolean })),
        activities: {
          processPayment: {
            input: ss(Schema.Struct({ amount: Schema.Number })),
            output: ss(Schema.Struct({ transactionId: Schema.String })),
          },
        },
      };

      expect(workflowDef).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
          activities: expect.objectContaining({
            processPayment: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
        }),
      );
    });

    it("should correctly define a workflow with signals", () => {
      const workflowDef: AnyWorkflowDefinition = {
        input: ss(Schema.Struct({ orderId: Schema.String })),
        output: ss(Schema.Struct({ success: Schema.Boolean })),
        signals: {
          cancel: {
            input: ss(Schema.Struct({ reason: Schema.String })),
          },
        },
      };

      expect(workflowDef).toEqual(
        expect.objectContaining({
          signals: expect.objectContaining({
            cancel: expect.objectContaining({ input: expect.anything() }),
          }),
        }),
      );
    });

    it("should correctly define a workflow with queries", () => {
      const workflowDef: AnyWorkflowDefinition = {
        input: ss(Schema.Struct({ orderId: Schema.String })),
        output: ss(Schema.Struct({ success: Schema.Boolean })),
        queries: {
          getStatus: {
            input: ss(Schema.Struct({ detailed: Schema.Boolean })),
            output: ss(Schema.Struct({ status: Schema.String })),
          },
        },
      };

      expect(workflowDef).toEqual(
        expect.objectContaining({
          queries: expect.objectContaining({
            getStatus: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
        }),
      );
    });

    it("should correctly define a workflow with updates", () => {
      const workflowDef: AnyWorkflowDefinition = {
        input: ss(Schema.Struct({ orderId: Schema.String })),
        output: ss(Schema.Struct({ success: Schema.Boolean })),
        updates: {
          changeQuantity: {
            input: ss(Schema.Struct({ quantity: Schema.Number })),
            output: ss(Schema.Struct({ updated: Schema.Boolean })),
          },
        },
      };

      expect(workflowDef).toEqual(
        expect.objectContaining({
          updates: expect.objectContaining({
            changeQuantity: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
        }),
      );
    });
  });

  describe("ContractDefinition", () => {
    it("should correctly define a contract with workflows", () => {
      const contract: ContractDefinition = {
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ success: Schema.Boolean })),
          },
        },
      };

      expect(contract).toEqual(
        expect.objectContaining({
          taskQueue: "test-queue",
          workflows: expect.objectContaining({
            processOrder: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
        }),
      );
    });

    it("should correctly define a contract with global activities", () => {
      const contract: ContractDefinition = {
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ success: Schema.Boolean })),
          },
        },
        activities: {
          log: {
            input: ss(Schema.Struct({ message: Schema.String })),
            output: ss(Schema.Void),
          },
        },
      };

      expect(contract).toEqual(
        expect.objectContaining({
          activities: expect.objectContaining({
            log: expect.objectContaining({ input: expect.anything(), output: expect.anything() }),
          }),
        }),
      );
    });
  });

  describe("Utility Types", () => {
    it("should extract workflow names as union", () => {
      const contract = {
        taskQueue: "test",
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
      } satisfies ContractDefinition;

      type WorkflowNames = InferWorkflowNames<typeof contract>;
      const name1: WorkflowNames = "processOrder";
      const name2: WorkflowNames = "sendNotification";

      expect(name1).toBe("processOrder");
      expect(name2).toBe("sendNotification");
    });

    it("should extract activity names as union", () => {
      const contract = {
        taskQueue: "test",
        workflows: {},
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
      } satisfies ContractDefinition;

      type ActivityNames = InferActivityNames<typeof contract>;
      const name1: ActivityNames = "log";
      const name2: ActivityNames = "sendEmail";

      expect(name1).toBe("log");
      expect(name2).toBe("sendEmail");
    });

    it("should extract workflow definitions", () => {
      const contract = {
        taskQueue: "test",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ success: Schema.Boolean })),
          },
        },
      } satisfies ContractDefinition;

      type Workflows = InferContractWorkflows<typeof contract>;
      const workflows: Workflows = contract.workflows;

      expect(workflows).toEqual(
        expect.objectContaining({
          processOrder: expect.objectContaining({
            input: expect.anything(),
            output: expect.anything(),
          }),
        }),
      );
    });
  });
});
