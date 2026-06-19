import { Client, Connection } from "@temporalio/client";
import {
  RuntimeClientError,
  TypedClient,
  WorkflowAlreadyStartedError,
  WorkflowExecutionNotFoundError,
  WorkflowFailedError,
  WorkflowNotFoundError,
  WorkflowValidationError,
} from "@temporal-contract/client";
import {
  orderProcessingContract,
  OrderSchema,
} from "@temporal-contract/sample-order-processing-contract";
import type { Schema } from "effect";
import { Effect, Exit, Cause, Option } from "effect";
import { match, P } from "ts-pattern";
import { logger } from "./logger.js";

type Order = Schema.Schema.Type<typeof OrderSchema>;

/**
 * Order Processing Client with Effect Pattern
 *
 * This client demonstrates how to interact with the unified order processing contract
 * using Effect for explicit error handling.
 *
 * Usage:
 *   1. Start Temporal server: temporal server start-dev
 *   2. Start a worker: cd examples/order-processing-worker && pnpm dev
 *   3. Run this client: cd examples/order-processing-client && pnpm dev
 */
async function run() {
  logger.info("Starting Order Processing Client (Effect)...");

  // Connect to Temporal server
  const connection = await Connection.connect({
    address: "localhost:7233",
  });

  const rawClient = new Client({
    connection,
    namespace: "default",
  });

  // Create type-safe client with Effect pattern
  const contractClient = TypedClient.create(orderProcessingContract, rawClient);

  // Example orders to process
  const orders: Order[] = [
    {
      orderId: `ORD-${Date.now()}-001`,
      customerId: "CUST-123",
      items: [
        {
          productId: "PROD-001",
          quantity: 2,
          price: 29.99,
        },
        {
          productId: "PROD-002",
          quantity: 1,
          price: 49.99,
        },
      ],
      totalAmount: 109.97,
    },
    {
      orderId: `ORD-${Date.now()}-002`,
      customerId: "CUST-456",
      items: [
        {
          productId: "PROD-003",
          quantity: 3,
          price: 19.99,
        },
      ],
      totalAmount: 59.97,
    },
  ];

  logger.info("Processing orders with Effect...");

  for (const order of orders) {
    logger.info({ order }, `Creating order: ${order.orderId}`);

    // Start workflow and get handle
    const handleExit = await Effect.runPromiseExit(
      contractClient.startWorkflow("processOrder", {
        workflowId: order.orderId,
        args: order,
      }),
    );

    // Handle workflow start errors
    if (Exit.isFailure(handleExit)) {
      const errorOption = Cause.failureOption(handleExit.cause);
      if (Option.isSome(errorOption)) {
        const error = errorOption.value;
        match(error)
          .with(P.instanceOf(WorkflowNotFoundError), (err) => {
            logger.error({ error: err, orderId: order.orderId }, "Workflow not found");
          })
          .with(P.instanceOf(WorkflowValidationError), (err) => {
            logger.error({ error: err, orderId: order.orderId }, "Workflow validation failed");
          })
          .with(P.instanceOf(WorkflowAlreadyStartedError), (err) => {
            // Idempotent fast-path: a workflow with this ID is already running
            // (or in retention). Production callers can re-fetch the existing
            // handle and continue; here we just log and move on.
            logger.warn(
              { error: err, orderId: order.orderId },
              "Workflow already started — skipping",
            );
          })
          .with(P.instanceOf(RuntimeClientError), (err) => {
            logger.error({ error: err, orderId: order.orderId }, "Failed to start workflow");
          })
          .exhaustive();
      }
      continue;
    }

    const handle = handleExit.value;
    logger.info({ workflowId: handle.workflowId }, `Workflow started: ${handle.workflowId}`);
    logger.info("Waiting for workflow result...");

    // Get workflow result
    const resultExit = await Effect.runPromiseExit(handle.result());

    // Handle workflow execution result
    if (Exit.isFailure(resultExit)) {
      const errorOption = Cause.failureOption(resultExit.cause);
      if (Option.isSome(errorOption)) {
        const error = errorOption.value;
        match(error)
          .with(P.instanceOf(WorkflowValidationError), (err) => {
            logger.error(
              { error: err, orderId: order.orderId },
              "Workflow result validation failed",
            );
          })
          .with(P.instanceOf(WorkflowFailedError), (err) => {
            logger.error(
              { error: err, orderId: order.orderId, cause: err.cause },
              "Workflow completed with failure",
            );
          })
          .with(P.instanceOf(WorkflowExecutionNotFoundError), (err) => {
            logger.error(
              { error: err, orderId: order.orderId },
              "Workflow execution not found in namespace",
            );
          })
          .with(P.instanceOf(RuntimeClientError), (err) => {
            logger.error({ error: err, orderId: order.orderId }, "Workflow execution failed");
          })
          .exhaustive();
      }
      continue;
    }

    const output = resultExit.value;
    // Handle successful result
    if (output.status === "completed") {
      logger.info(
        {
          orderId: output.orderId,
          transactionId: output.transactionId,
          trackingNumber: output.trackingNumber,
        },
        `Order ${output.orderId} completed successfully!`,
      );
    } else {
      logger.error(
        {
          orderId: output.orderId,
          failureReason: output.failureReason,
          errorCode: output.errorCode,
        },
        `Order ${output.orderId} failed`,
      );
    }
  }

  // Example using executeWorkflow with Effect pattern
  logger.info("\nExample: Using executeWorkflow with Effect...");

  const exampleOrder: Order = {
    orderId: `ORD-${Date.now()}-EXAMPLE`,
    customerId: "CUST-789",
    items: [
      {
        productId: "PROD-004",
        quantity: 1,
        price: 99.99,
      },
    ],
    totalAmount: 99.99,
  };

  // Execute workflow and handle result
  const execExit = await Effect.runPromiseExit(
    contractClient.executeWorkflow("processOrder", {
      workflowId: exampleOrder.orderId,
      args: exampleOrder,
    }),
  );

  // Handle result with pattern matching
  if (Exit.isSuccess(execExit)) {
    const output = execExit.value;
    const summary = {
      id: output.orderId,
      success: output.status === "completed",
      message:
        output.status === "completed"
          ? `Order completed with tracking: ${output.trackingNumber}`
          : `Order failed: ${output.failureReason}`,
    };
    logger.info({ data: summary }, `Order summary: ${summary.message}`);
  } else {
    const errorOption = Cause.failureOption(execExit.cause);
    if (Option.isSome(errorOption)) {
      match(errorOption.value)
        .with(P.instanceOf(WorkflowNotFoundError), (err) => {
          logger.error({ error: err }, "Workflow not found");
        })
        .with(P.instanceOf(WorkflowValidationError), (err) => {
          logger.error({ error: err }, "Validation failed");
        })
        .with(P.instanceOf(WorkflowAlreadyStartedError), (err) => {
          logger.warn({ error: err }, "Workflow already started");
        })
        .with(P.instanceOf(WorkflowFailedError), (err) => {
          logger.error({ error: err, cause: err.cause }, "Workflow completed with failure");
        })
        .with(P.instanceOf(WorkflowExecutionNotFoundError), (err) => {
          logger.error({ error: err }, "Workflow execution not found in namespace");
        })
        .with(P.instanceOf(RuntimeClientError), (err) => {
          logger.error({ error: err }, "Workflow execution failed");
        })
        .exhaustive();
    }
  }

  logger.info("\nDone!");
  logger.info("");
  logger.info("Benefits of Effect:");
  logger.info("   - Explicit error handling - no hidden exceptions");
  logger.info("   - Type-safe error values");
  logger.info("   - Functional composition with Effect combinators");
  logger.info("   - Railway-oriented programming");
  logger.info("   - Exhaustive error matching with ts-pattern");

  process.exit(0);
}

run().catch((err) => {
  logger.error({ err }, "Client failed");
  process.exit(1);
});
