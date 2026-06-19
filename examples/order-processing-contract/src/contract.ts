import { defineContract } from "@temporal-contract/contract";
import { Schema } from "effect";
import {
  OrderSchema,
  OrderItemSchema,
  PaymentResultSchema,
  InventoryReservationSchema,
  ShippingResultSchema,
  OrderResultSchema,
} from "./schemas.js";

// `Schema.standardSchemaV1(s)` attaches `~standard` (version, vendor, types)
// so the contract builder's `isStandardSchema` guard passes, and so that
// `StandardSchemaV1.InferOutput<typeof s>` resolves to the correct TS type
// instead of `unknown`.
const ss = Schema.standardSchemaV1;

/**
 * Order Processing Contract
 *
 * This contract defines a unified order processing system with:
 * - Global activities for logging and notifications
 * - A workflow for processing orders with payment, inventory, and shipping
 * - Support for both standard Promise-based and Result/Future pattern implementations
 *
 * The contract uses domain schemas as the source of truth for business entities.
 */

// ============================================================================
// Contract Definition
// ============================================================================

export const orderProcessingContract = defineContract({
  taskQueue: "order-processing",

  /**
   * Global activities available to all workflows
   */
  activities: {
    /**
     * Send a notification to a customer
     */
    sendNotification: {
      input: ss(
        Schema.Struct({
          customerId: Schema.String,
          subject: Schema.String,
          message: Schema.String,
        }),
      ),
      output: ss(Schema.Void),
    },
  },

  /**
   * Workflows in this contract
   */
  workflows: {
    /**
     * Process an order from payment to shipping
     */
    processOrder: {
      input: ss(OrderSchema),
      output: ss(OrderResultSchema),

      /**
       * Activities specific to the processOrder workflow
       */
      activities: {
        /**
         * Process payment for the order
         */
        processPayment: {
          input: ss(Schema.Struct({ customerId: Schema.String, amount: Schema.Number })),
          output: ss(PaymentResultSchema),
        },

        /**
         * Reserve inventory for the order items
         */
        reserveInventory: {
          input: ss(Schema.Array(OrderItemSchema)),
          output: ss(InventoryReservationSchema),
        },

        /**
         * Release reserved inventory
         */
        releaseInventory: {
          input: ss(Schema.String),
          output: ss(Schema.Void),
        },

        /**
         * Create a shipment for the order
         */
        createShipment: {
          input: ss(Schema.Struct({ orderId: Schema.String, customerId: Schema.String })),
          output: ss(ShippingResultSchema),
        },

        /**
         * Refund a payment (used in case of errors)
         */
        refundPayment: {
          input: ss(Schema.String),
          output: ss(Schema.Void),
        },
      },
    },
  },
});
