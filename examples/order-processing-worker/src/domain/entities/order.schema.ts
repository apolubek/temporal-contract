/**
 * Domain Entity Types - Inferred from contract package schemas
 *
 * These types are inferred locally for use within the worker implementation.
 * The schemas themselves are defined in the contract package.
 */

import type { Schema } from "effect";
import {
  OrderItemSchema,
  PaymentResultSchema,
  InventoryReservationSchema,
  ShippingResultSchema,
} from "@temporal-contract/sample-order-processing-contract";

export type OrderItem = Schema.Schema.Type<typeof OrderItemSchema>;
export type PaymentResult = Schema.Schema.Type<typeof PaymentResultSchema>;
export type InventoryReservation = Schema.Schema.Type<typeof InventoryReservationSchema>;
export type ShippingResult = Schema.Schema.Type<typeof ShippingResultSchema>;
