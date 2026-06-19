import { describe, expect, it } from "vitest";
import {
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
} from "./builder.js";
import { Schema } from "effect";

const ss = Schema.standardSchemaV1;

describe("Helper Functions", () => {
  describe("defineActivity", () => {
    it("should create an activity definition", () => {
      const activity = defineActivity({
        input: ss(Schema.Struct({ value: Schema.String })),
        output: ss(Schema.Struct({ result: Schema.String })),
      });

      expect(activity).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
        }),
      );
    });
  });

  describe("defineSignal", () => {
    it("should create a signal definition", () => {
      const signal = defineSignal({
        input: ss(Schema.Struct({ message: Schema.String })),
      });

      expect(signal).toEqual(
        expect.objectContaining({
          input: expect.anything(),
        }),
      );
    });

    it("should work with primitive types", () => {
      const signal = defineSignal({
        input: ss(Schema.String),
      });

      expect(signal).toEqual(
        expect.objectContaining({
          input: expect.anything(),
        }),
      );
    });
  });

  describe("defineQuery", () => {
    it("should create a query definition", () => {
      const query = defineQuery({
        input: ss(Schema.Struct({ id: Schema.String })),
        output: ss(Schema.Struct({ status: Schema.String })),
      });

      expect(query).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
        }),
      );
    });

    it("should work with void input", () => {
      const query = defineQuery({
        input: ss(Schema.Void),
        output: ss(Schema.Struct({ count: Schema.Number })),
      });

      expect(query).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
        }),
      );
    });
  });

  describe("defineUpdate", () => {
    it("should create an update definition", () => {
      const update = defineUpdate({
        input: ss(Schema.Struct({ value: Schema.Number })),
        output: ss(Schema.Struct({ newValue: Schema.Number })),
      });

      expect(update).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
        }),
      );
    });
  });

  describe("defineWorkflow", () => {
    it("should create a workflow definition", () => {
      const workflow = defineWorkflow({
        input: ss(Schema.Struct({ orderId: Schema.String })),
        output: ss(Schema.Struct({ status: Schema.String })),
      });

      expect(workflow).toEqual(
        expect.objectContaining({
          input: expect.anything(),
          output: expect.anything(),
        }),
      );
    });

    it("should support all interaction types", () => {
      const workflow = defineWorkflow({
        input: ss(Schema.Struct({ orderId: Schema.String })),
        output: ss(Schema.Struct({ status: Schema.String })),
        activities: {
          processPayment: {
            input: ss(Schema.Struct({ amount: Schema.Number })),
            output: ss(Schema.Struct({ success: Schema.Boolean })),
          },
        },
        signals: {
          cancelOrder: {
            input: ss(Schema.Struct({ reason: Schema.String })),
          },
        },
        queries: {
          getStatus: {
            input: ss(Schema.Void),
            output: ss(Schema.Struct({ status: Schema.String })),
          },
        },
        updates: {
          updateAmount: {
            input: ss(Schema.Struct({ newAmount: Schema.Number })),
            output: ss(Schema.Struct({ updated: Schema.Boolean })),
          },
        },
      });

      expect(workflow).toEqual(
        expect.objectContaining({
          activities: expect.objectContaining({
            processPayment: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
          signals: expect.objectContaining({
            cancelOrder: expect.objectContaining({ input: expect.anything() }),
          }),
          queries: expect.objectContaining({
            getStatus: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
          updates: expect.objectContaining({
            updateAmount: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
        }),
      );
    });
  });
});
