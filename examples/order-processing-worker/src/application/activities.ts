import { orderProcessingContract } from "@temporal-contract/sample-order-processing-contract";
import {
  ApplicationFailure,
  declareActivitiesHandler,
  type ActivitiesHandler,
} from "@temporal-contract/worker/activity";
import { Effect } from "effect";
import {
  createShipmentUseCase,
  processPaymentUseCase,
  refundPaymentUseCase,
  releaseInventoryUseCase,
  reserveInventoryUseCase,
  sendNotificationUseCase,
} from "../dependencies.js";

/**
 * Translate an arbitrary thrown value into a Temporal `ApplicationFailure`.
 * Used by every activity below to wrap use-case rejections in the
 * `Effect.fail(...)` slot without each site repeating the boilerplate.
 */
const toApplicationFailure = (type: string, fallback: string, error: unknown): ApplicationFailure =>
  ApplicationFailure.create({
    type,
    message: error instanceof Error ? error.message : fallback,
    ...(error instanceof Error ? { cause: error } : {}),
  });

/**
 * Activity implementations using Effect's error channel pattern.
 *
 * Instead of throwing exceptions, activities return:
 *   - Effect.succeed(value) for success
 *   - Effect.fail(ApplicationFailure) for failures (or an `Effect.tryPromise`
 *     chain that maps a rejection into an `ApplicationFailure`).
 *
 * All technical exceptions MUST be caught and wrapped in `ApplicationFailure`
 * (Temporal's first-class failure shape, re-exported from
 * `@temporal-contract/worker/activity` for convenience). Per-instance
 * `nonRetryable: true` opts a specific failure out of the configured
 * retry policy.
 *
 * Benefits:
 *   - Explicit error types in function signatures
 *   - Per-instance `nonRetryable` flag for permanent failures
 *   - Functional composition with Effect combinators
 *   - Native Temporal serialization across the activity → workflow boundary
 */

// ============================================================================
// Activities Handler
// ============================================================================

/**
 * Create the activities handler with Effect's error channel pattern.
 * Activities are thin wrappers that delegate to use cases.
 * All activities return `Effect.Effect<T, ApplicationFailure>`.
 *
 * Domain errors are wrapped in `ApplicationFailure` so Temporal applies the
 * configured retry policy. Set `nonRetryable: true` for permanent failures
 * (e.g. validation rejections, insufficient funds).
 */
export const activities: ActivitiesHandler<typeof orderProcessingContract> =
  declareActivitiesHandler({
    contract: orderProcessingContract,
    activities: {
      sendNotification: ({ customerId, subject, message }) =>
        Effect.tryPromise({
          try: () => sendNotificationUseCase.execute(customerId, subject, message),
          catch: (error) =>
            toApplicationFailure("NOTIFICATION_FAILED", "Failed to send notification", error),
        }),

      processOrder: {
        processPayment: ({ customerId, amount }) =>
          Effect.tryPromise({
            try: () => processPaymentUseCase.execute(customerId, amount),
            catch: (error) =>
              toApplicationFailure("PAYMENT_FAILED", "Payment processing failed", error),
          }),

        reserveInventory: (items) =>
          Effect.tryPromise({
            // Schema.Array produces a readonly tuple; spread to satisfy mutable signature.
            try: () => reserveInventoryUseCase.execute([...items]),
            catch: (error) =>
              toApplicationFailure(
                "INVENTORY_RESERVATION_FAILED",
                "Inventory reservation failed",
                error,
              ),
          }),

        releaseInventory: (reservationId) =>
          Effect.tryPromise({
            try: () => releaseInventoryUseCase.execute(reservationId),
            catch: (error) =>
              toApplicationFailure("INVENTORY_RELEASE_FAILED", "Inventory release failed", error),
          }),

        createShipment: ({ orderId, customerId }) =>
          Effect.tryPromise({
            try: () => createShipmentUseCase.execute(orderId, customerId),
            catch: (error) =>
              toApplicationFailure("SHIPMENT_CREATION_FAILED", "Shipment creation failed", error),
          }),

        refundPayment: (transactionId) =>
          Effect.tryPromise({
            try: () => refundPaymentUseCase.execute(transactionId),
            catch: (error) => toApplicationFailure("REFUND_FAILED", "Refund failed", error),
          }),
      },
    },
  });
