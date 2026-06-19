import { describe, expect, it } from "vitest";
import { defineContract } from "./builder.js";
import { Schema } from "effect";

// Wrap Effect schemas to satisfy StandardSchemaV1 (adds `~standard` property).
const ss = Schema.standardSchemaV1;

describe("Contract Builder", () => {
  describe("defineContract", () => {
    it("should create a contract with workflows", () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ status: Schema.String })),
          },
        },
      });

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

    it("should create a contract with global activities", () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          simpleWorkflow: {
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
      });

      expect(contract).toEqual(
        expect.objectContaining({
          activities: expect.objectContaining({
            sendEmail: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
        }),
      );
    });

    it("should create a contract with workflow-specific activities", () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ status: Schema.String })),
            activities: {
              validateInventory: {
                input: ss(Schema.Struct({ orderId: Schema.String })),
                output: ss(Schema.Struct({ available: Schema.Boolean })),
              },
              processPayment: {
                input: ss(Schema.Struct({ amount: Schema.Number })),
                output: ss(Schema.Struct({ transactionId: Schema.String })),
              },
            },
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            processOrder: expect.objectContaining({
              activities: expect.objectContaining({
                validateInventory: expect.objectContaining({
                  input: expect.anything(),
                  output: expect.anything(),
                }),
                processPayment: expect.objectContaining({
                  input: expect.anything(),
                  output: expect.anything(),
                }),
              }),
            }),
          }),
        }),
      );
    });

    it("should support signals in workflow definitions", () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ status: Schema.String })),
            signals: {
              cancel: {
                input: ss(Schema.Struct({ reason: Schema.String })),
              },
              addItem: {
                input: ss(Schema.Struct({ itemId: Schema.String, quantity: Schema.Number })),
              },
            },
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            processOrder: expect.objectContaining({
              signals: expect.objectContaining({
                cancel: expect.objectContaining({
                  input: expect.anything(),
                }),
                addItem: expect.objectContaining({
                  input: expect.anything(),
                }),
              }),
            }),
          }),
        }),
      );
    });

    it("should support queries in workflow definitions", () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ status: Schema.String })),
            queries: {
              getStatus: {
                input: ss(Schema.Struct({})),
                output: ss(Schema.Struct({ status: Schema.String, progress: Schema.Number })),
              },
              getTotal: {
                input: ss(Schema.Struct({})),
                output: ss(Schema.Struct({ amount: Schema.Number })),
              },
            },
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            processOrder: expect.objectContaining({
              queries: expect.objectContaining({
                getStatus: expect.objectContaining({
                  input: expect.anything(),
                  output: expect.anything(),
                }),
                getTotal: expect.objectContaining({
                  input: expect.anything(),
                  output: expect.anything(),
                }),
              }),
            }),
          }),
        }),
      );
    });

    it("should support updates in workflow definitions", () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ status: Schema.String })),
            updates: {
              updateDiscount: {
                input: ss(Schema.Struct({ percentage: Schema.Number })),
                output: ss(Schema.Struct({ newTotal: Schema.Number })),
              },
              updateShippingAddress: {
                input: ss(Schema.Struct({ address: Schema.String })),
                output: ss(Schema.Struct({ updated: Schema.Boolean })),
              },
            },
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            processOrder: expect.objectContaining({
              updates: expect.objectContaining({
                updateDiscount: expect.objectContaining({
                  input: expect.anything(),
                  output: expect.anything(),
                }),
                updateShippingAddress: expect.objectContaining({
                  input: expect.anything(),
                  output: expect.anything(),
                }),
              }),
            }),
          }),
        }),
      );
    });

    it("should support multiple workflows", () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String })),
            output: ss(Schema.Struct({ status: Schema.String })),
          },
          cancelOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String, reason: Schema.String })),
            output: ss(Schema.Struct({ cancelled: Schema.Boolean })),
          },
          refundOrder: {
            input: ss(Schema.Struct({ orderId: Schema.String, amount: Schema.Number })),
            output: ss(Schema.Struct({ refunded: Schema.Boolean, transactionId: Schema.String })),
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            processOrder: expect.anything(),
            cancelOrder: expect.anything(),
            refundOrder: expect.anything(),
          }),
        }),
      );
    });

    it("should validate single parameter pattern", () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          simpleWorkflow: {
            input: ss(Schema.String),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
          complexWorkflow: {
            input: ss(
              Schema.Struct({
                orderId: Schema.String,
                customerId: Schema.String,
                amount: Schema.Number,
              }),
            ),
            output: ss(Schema.Struct({ success: Schema.Boolean })),
          },
          arrayWorkflow: {
            input: ss(
              Schema.Array(
                Schema.Struct({
                  id: Schema.String,
                  value: Schema.Number,
                }),
              ),
            ),
            output: ss(Schema.Struct({ processed: Schema.Number })),
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            simpleWorkflow: expect.objectContaining({ input: expect.anything() }),
            complexWorkflow: expect.objectContaining({ input: expect.anything() }),
            arrayWorkflow: expect.objectContaining({ input: expect.anything() }),
          }),
        }),
      );
    });

    it("should preserve type information", () => {
      const contract = defineContract({
        taskQueue: "my-queue",
        workflows: {
          myWorkflow: {
            input: ss(Schema.Struct({ id: Schema.String })),
            output: ss(Schema.Struct({ success: Schema.Boolean })),
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          taskQueue: "my-queue",
        }),
      );
    });
  });

  describe("defineContract validation", () => {
    it("should throw when taskQueue is empty", () => {
      expect(() =>
        defineContract({
          taskQueue: "",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("taskQueue cannot be empty");
    });

    it("should throw when taskQueue is only whitespace", () => {
      expect(() =>
        defineContract({
          taskQueue: "   ",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("Contract validation failed");
    });

    it("should throw when no workflows are defined", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {},
        }),
      ).toThrow("at least one workflow is required");
    });

    it("should throw when workflow name is invalid", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            "invalid-name": {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("must be a valid JavaScript identifier");
    });

    it("should throw when global activity name is invalid", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
          activities: {
            "send-email": {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("must be a valid JavaScript identifier");
    });

    it("should throw when workflow activity conflicts with global activity", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            processOrder: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              activities: {
                sendEmail: {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
          },
          activities: {
            sendEmail: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow(
        'workflow "processOrder" has activity "sendEmail" that conflicts with a global activity. Consider renaming the workflow-specific activity or removing the global activity "sendEmail".',
      );
    });

    it("should throw when two workflows declare activities with the same name", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            processOrder: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              activities: {
                charge: {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
            processRefund: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              activities: {
                charge: {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
          },
        }),
      ).toThrow(
        'workflow "processRefund" has activity "charge" that conflicts with the same-named activity in workflow "processOrder". Activities share a single flat namespace at runtime — rename one of them.',
      );
    });

    it("should not misclassify a workflow named 'global' as the global activity scope", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            global: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              activities: {
                send: {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
            other: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              activities: {
                send: {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
          },
        }),
      ).toThrow(
        'workflow "other" has activity "send" that conflicts with the same-named activity in workflow "global". Activities share a single flat namespace at runtime — rename one of them.',
      );
    });

    it("should throw when signal name is invalid", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              signals: {
                "cancel-order": {
                  input: ss(Schema.Struct({})),
                },
              },
            },
          },
        }),
      ).toThrow("must be a valid JavaScript identifier");
    });

    it("should throw when query name is invalid", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              queries: {
                "get-status": {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
          },
        }),
      ).toThrow("must be a valid JavaScript identifier");
    });

    it("should throw when update name is invalid", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              updates: {
                "update-amount": {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
          },
        }),
      ).toThrow("must be a valid JavaScript identifier");
    });

    it("should allow valid camelCase names", () => {
      expect(() =>
        defineContract({
          taskQueue: "test-queue",
          workflows: {
            processOrder: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              activities: {
                sendEmail: {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
              signals: {
                cancelOrder: {
                  input: ss(Schema.Struct({})),
                },
              },
              queries: {
                getStatus: {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
              updates: {
                updateAmount: {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
          },
        }),
      ).not.toThrow();
    });

    it("should allow names with underscores and dollar signs", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            process_order: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
            $process: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
          activities: {
            send_email: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
            $send: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).not.toThrow();
    });
  });

  describe("Edge Cases", () => {
    it("should handle empty object schemas", () => {
      const contract = defineContract({
        taskQueue: "test",
        workflows: {
          empty: {
            input: ss(Schema.Struct({})),
            output: ss(Schema.Struct({})),
          },
        },
      });
      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            empty: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
        }),
      );
    });

    it("should handle void input", () => {
      const contract = defineContract({
        taskQueue: "test",
        workflows: {
          noInput: {
            input: ss(Schema.Void),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
      });
      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            noInput: expect.objectContaining({
              input: expect.anything(),
              output: expect.anything(),
            }),
          }),
        }),
      );
    });

    it("should handle workflows without activities, signals, queries, or updates", () => {
      const contract = defineContract({
        taskQueue: "test",
        workflows: {
          simple: {
            input: ss(Schema.String),
            output: ss(Schema.String),
          },
        },
      });
      const workflow = contract.workflows.simple;
      expect(workflow).toEqual(
        expect.objectContaining({ input: expect.anything(), output: expect.anything() }),
      );
      expect("activities" in workflow).toBe(false);
      expect("signals" in workflow).toBe(false);
      expect("queries" in workflow).toBe(false);
      expect("updates" in workflow).toBe(false);
    });

    it("should handle contract without global activities", () => {
      const contract = defineContract({
        taskQueue: "test",
        workflows: {
          test: {
            input: ss(Schema.Struct({})),
            output: ss(Schema.Struct({})),
          },
        },
      });
      expect(contract).toEqual(expect.objectContaining({ workflows: expect.anything() }));
      expect("activities" in contract).toBe(false);
    });

    it("should throw when workflow is missing input", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            // @ts-expect-error - Testing validation with missing input
            test: {
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("Contract validation failed");
    });

    it("should throw when workflow is missing output", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            // @ts-expect-error - Testing validation with missing output
            test: {
              input: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("Contract validation failed");
    });

    it("should throw when activity is missing input", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
          activities: {
            // @ts-expect-error - Testing validation with missing input
            test: {
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("Contract validation failed");
    });

    it("should throw when activity is missing output", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
            },
          },
          activities: {
            // @ts-expect-error - Testing validation with missing output
            test: {
              input: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("Contract validation failed");
    });

    it("should throw when workflow activity name is invalid", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              output: ss(Schema.Struct({})),
              activities: {
                "invalid-name": {
                  input: ss(Schema.Struct({})),
                  output: ss(Schema.Struct({})),
                },
              },
            },
          },
        }),
      ).toThrow("must be a valid JavaScript identifier");
    });

    it("should throw when input is not a Standard Schema", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              // @ts-expect-error - Testing validation with invalid input type
              input: "not a schema",
              output: ss(Schema.Struct({})),
            },
          },
        }),
      ).toThrow("Contract validation failed");
    });

    it("should throw when output is not a Standard Schema", () => {
      expect(() =>
        defineContract({
          taskQueue: "test",
          workflows: {
            test: {
              input: ss(Schema.Struct({})),
              // @ts-expect-error - Testing validation with invalid output type
              output: { invalid: true },
            },
          },
        }),
      ).toThrow("Contract validation failed");
    });
  });

  describe("Standard Schema compatibility", () => {
    it("should work with Valibot schemas", async () => {
      const v = await import("valibot");

      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: v.object({ orderId: v.string() }),
            output: v.object({ status: v.string() }),
          },
        },
        activities: {
          sendEmail: {
            input: v.object({ to: v.string(), subject: v.string() }),
            output: v.object({ sent: v.boolean() }),
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          taskQueue: "test-queue",
          workflows: expect.objectContaining({ processOrder: expect.anything() }),
          activities: expect.objectContaining({ sendEmail: expect.anything() }),
        }),
      );

      // Verify Standard Schema properties exist
      expect(contract.workflows.processOrder.input["~standard"]).toBeDefined();
      expect(contract.workflows.processOrder.input["~standard"].version).toBe(1);
      expect(contract.workflows.processOrder.input["~standard"].vendor).toBe("valibot");
    });

    it("should work with ArkType schemas", async () => {
      const { type } = await import("arktype");

      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processOrder: {
            input: type({ orderId: "string" }),
            output: type({ status: "string" }),
          },
        },
        activities: {
          validatePayment: {
            input: type({ amount: "number" }),
            output: type({ valid: "boolean" }),
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          taskQueue: "test-queue",
          workflows: expect.objectContaining({ processOrder: expect.anything() }),
          activities: expect.objectContaining({ validatePayment: expect.anything() }),
        }),
      );

      // Verify Standard Schema properties exist
      expect(contract.workflows.processOrder.input["~standard"]).toBeDefined();
      expect(contract.workflows.processOrder.input["~standard"].version).toBe(1);
      expect(contract.workflows.processOrder.input["~standard"].vendor).toBe("arktype");
    });

    it("should work with Effect schemas (via standardSchemaV1 wrapper)", async () => {
      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processEffect: {
            input: ss(Schema.Struct({ id: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            processEffect: expect.anything(),
          }),
        }),
      );

      // Verify Standard Schema properties exist on wrapped Effect schemas
      expect(contract.workflows.processEffect.input["~standard"]).toBeDefined();
      expect(contract.workflows.processEffect.input["~standard"].version).toBe(1);
      expect(contract.workflows.processEffect.input["~standard"].vendor).toBe("effect");
    });

    it("should work with mixed validation libraries", async () => {
      const v = await import("valibot");
      const { type } = await import("arktype");

      const contract = defineContract({
        taskQueue: "test-queue",
        workflows: {
          processEffect: {
            input: ss(Schema.Struct({ id: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
          processValibot: {
            input: v.object({ id: v.string() }),
            output: v.object({ result: v.string() }),
          },
          processArkType: {
            input: type({ id: "string" }),
            output: type({ result: "string" }),
          },
        },
      });

      expect(contract).toEqual(
        expect.objectContaining({
          workflows: expect.objectContaining({
            processEffect: expect.anything(),
            processValibot: expect.anything(),
            processArkType: expect.anything(),
          }),
        }),
      );

      // Verify each has correct vendor
      expect(contract.workflows.processEffect.input["~standard"].vendor).toBe("effect");
      expect(contract.workflows.processValibot.input["~standard"].vendor).toBe("valibot");
      expect(contract.workflows.processArkType.input["~standard"].vendor).toBe("arktype");
    });
  });
});
