import { describe, expect, it } from "vitest";
import { Effect, Schema } from "effect";
import {
  ActivityDefinitionNotFoundError,
  ActivityInputValidationError,
  ActivityOutputValidationError,
} from "./errors.js";
import type { ContractDefinition } from "@temporal-contract/contract";
import { ApplicationFailure, declareActivitiesHandler } from "./activity.js";

const ss = Schema.standardSchemaV1;

describe("Worker Effect Package", () => {
  describe("declareActivitiesHandler", () => {
    it("should create an activities handler with Effect pattern", () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {
          testWorkflow: {
            input: ss(Schema.Struct({ value: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
        activities: {
          sendEmail: {
            input: ss(
              Schema.Struct({ to: Schema.String, subject: Schema.String, body: Schema.String }),
            ),
            output: ss(Schema.Struct({ sent: Schema.Boolean })),
          },
        },
      } satisfies ContractDefinition;

      // WHEN
      const activities = declareActivitiesHandler({
        contract,
        activities: {
          testWorkflow: {},
          sendEmail: () => Effect.succeed({ sent: true }),
        },
      });

      // THEN
      expect(activities).toEqual(
        expect.objectContaining({
          sendEmail: expect.any(Function),
        }),
      );
    });

    it("should validate activity input with Effect schema", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          processPayment: {
            input: ss(Schema.Struct({ amount: Schema.Number, currency: Schema.String })),
            output: ss(Schema.Struct({ transactionId: Schema.String })),
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          processPayment: (args) => Effect.succeed({ transactionId: `tx-${args.amount}` }),
        },
      });

      // WHEN - valid input
      const result = await activities.processPayment({ amount: 100, currency: "USD" });

      // THEN - valid input should work
      expect(result).toEqual(expect.objectContaining({ transactionId: "tx-100" }));

      // WHEN - invalid input
      // THEN - invalid input should throw
      await expect(
        // @ts-expect-error
        activities.processPayment({ amount: "invalid", currency: "USD" }),
      ).rejects.toThrow();
    });

    it("should validate activity output with Effect schema", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          fetchData: {
            input: ss(Schema.Struct({ id: Schema.String })),
            output: ss(Schema.Struct({ data: Schema.String, timestamp: Schema.Number })),
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          fetchData: (args) => Effect.succeed({ data: `data-${args.id}`, timestamp: 123 }),
        },
      });

      // WHEN
      const result = await activities.fetchData({ id: "abc" });

      // THEN
      expect(result).toEqual(expect.objectContaining({ data: "data-abc", timestamp: 123 }));

      // WHEN - bad activities producing invalid output
      const badActivities = declareActivitiesHandler({
        contract,
        activities: {
          fetchData: (
            _args,
          ): Effect.Effect<{ data: string; timestamp: number }, ApplicationFailure> =>
            // @ts-expect-error - intentionally returning invalid output
            Effect.succeed({ data: "test" }), // Missing timestamp
        },
      });

      // THEN - invalid output should throw
      await expect(badActivities["fetchData"]({ id: "abc" })).rejects.toThrow();
    });

    it("should handle Effect.succeed() by returning value", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          successActivity: {
            input: ss(Schema.Struct({ value: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          successActivity: (args) => Effect.succeed({ result: `success-${args.value}` }),
        },
      });

      // WHEN
      const result = await activities.successActivity({ value: "test" });

      // THEN
      expect(result).toEqual(expect.objectContaining({ result: "success-test" }));
    });

    it("should handle Effect.fail() by throwing exception", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          failingActivity: {
            input: ss(Schema.Struct({ value: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          failingActivity: (_args) =>
            Effect.fail(
              ApplicationFailure.create({
                type: "ACTIVITY_FAILED",
                message: "Something went wrong",
                details: [{ info: "additional details" }],
              }),
            ),
        },
      });

      // WHEN / THEN - should throw the ApplicationFailure unchanged so
      // Temporal recognizes the type/message/details when serializing.
      const rejected = await activities.failingActivity({ value: "test" }).then(
        () => {
          throw new Error("expected rejection");
        },
        (err: unknown) => err,
      );
      expect(rejected).toBeInstanceOf(ApplicationFailure);
      expect((rejected as ApplicationFailure).type).toBe("ACTIVITY_FAILED");
      expect((rejected as ApplicationFailure).message).toBe("Something went wrong");
      expect((rejected as ApplicationFailure).details).toEqual([{ info: "additional details" }]);
    });

    it("preserves `nonRetryable: true` when unwrapping Effect.fail() and rethrowing the ApplicationFailure", async () => {
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          permanentlyFailingActivity: {
            input: ss(Schema.Struct({})),
            output: ss(Schema.Struct({})),
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          permanentlyFailingActivity: (_args) =>
            Effect.fail(
              ApplicationFailure.create({
                type: "PERMANENT",
                message: "do not retry",
                nonRetryable: true,
              }),
            ),
        },
      });

      const rejected = await activities.permanentlyFailingActivity({}).then(
        () => {
          throw new Error("expected rejection");
        },
        (err: unknown) => err,
      );
      expect(rejected).toBeInstanceOf(ApplicationFailure);
      expect((rejected as ApplicationFailure).nonRetryable).toBe(true);
    });

    it("should handle async work properly", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          asyncActivity: {
            input: ss(Schema.Struct({ delay: Schema.Number })),
            output: ss(Schema.Struct({ completed: Schema.Boolean })),
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          asyncActivity: (args) =>
            Effect.promise<{ completed: boolean }>(
              () =>
                new Promise((resolve) => {
                  setTimeout(() => resolve({ completed: true }), args.delay);
                }),
            ),
        },
      });

      // WHEN
      const result = await activities.asyncActivity({ delay: 10 });

      // THEN
      expect(result).toEqual(expect.objectContaining({ completed: true }));
    });

    it("should support workflow-specific activities", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {
          orderWorkflow: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ status: Schema.String })),
            activities: {
              validateOrder: {
                input: ss(Schema.Struct({ orderId: Schema.String })),
                output: ss(Schema.Struct({ valid: Schema.Boolean })),
              },
            },
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          orderWorkflow: {
            validateOrder: (args) => Effect.succeed({ valid: args.orderId.length > 0 }),
          },
        },
      });

      // WHEN
      const result = await activities.validateOrder({ orderId: "123" });

      // THEN
      expect(result).toEqual(expect.objectContaining({ valid: true }));
    });

    it("should throw if activity definition is not found", () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          validActivity: {
            input: ss(Schema.Struct({ value: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
      } satisfies ContractDefinition;

      // WHEN / THEN
      expect(() => {
        declareActivitiesHandler({
          contract,
          activities: {
            validActivity: (_args: unknown) => Effect.succeed({ result: "test" }),
            // @ts-expect-error - intentionally missing activity definition
            unknownActivity: (_args: unknown) => Effect.succeed({ result: "test" }),
          },
        });
      }).toThrowError(new ActivityDefinitionNotFoundError("unknownActivity", ["validActivity"]));
    });
  });

  describe("Error Handling", () => {
    it("should throw ActivityInputValidationError for invalid input", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          strictActivity: {
            input: ss(
              Schema.Struct({
                amount: Schema.Number.pipe(Schema.positive()),
                email: Schema.String.pipe(Schema.pattern(/.+@.+/)),
              }),
            ),
            output: ss(Schema.Struct({ success: Schema.Boolean })),
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          strictActivity: (_args) => Effect.succeed({ success: true }),
        },
      });

      // WHEN / THEN
      const error = await activities.strictActivity({ amount: -10, email: "invalid" }).then(
        () => {
          throw new Error("expected rejection");
        },
        (e: unknown) => e,
      );
      expect(error).toBeInstanceOf(ActivityInputValidationError);
      expect(error).toMatchObject({
        activityName: "strictActivity",
        message: expect.stringContaining("strictActivity"),
      });
    });

    it("should throw ActivityOutputValidationError for invalid output", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {},
        activities: {
          strictOutputActivity: {
            input: ss(Schema.Struct({ id: Schema.String })),
            output: ss(
              Schema.Struct({
                value: Schema.Number,
                status: Schema.Literal("active", "inactive"),
              }),
            ),
          },
        },
      } satisfies ContractDefinition;

      const activities = declareActivitiesHandler({
        contract,
        activities: {
          strictOutputActivity: (_args) =>
            // @ts-expect-error - intentionally returning invalid output
            Effect.succeed({ value: "not-a-number", status: "active" }),
        },
      });

      // WHEN / THEN
      const error = await activities.strictOutputActivity({ id: "123" }).then(
        () => {
          throw new Error("expected rejection");
        },
        (e: unknown) => e,
      );
      expect(error).toBeInstanceOf(ActivityOutputValidationError);
      expect(error).toMatchObject({
        activityName: "strictOutputActivity",
        message: expect.stringContaining("strictOutputActivity"),
      });
    });
  });
});
