import { Schema } from "effect";

/**
 * Domain Schemas - Source of truth for business entities
 */

export const OrderItemSchema = Schema.Struct({
  productId: Schema.String,
  quantity: Schema.Number.pipe(Schema.positive()),
  price: Schema.Number.pipe(Schema.positive()),
});

export const OrderSchema = Schema.Struct({
  orderId: Schema.String,
  customerId: Schema.String,
  items: Schema.Array(OrderItemSchema),
  totalAmount: Schema.Number.pipe(Schema.positive()),
});

export const PaymentResultSchema = Schema.Union(
  Schema.Struct({
    status: Schema.Literal("success"),
    transactionId: Schema.String,
    paidAmount: Schema.Number,
  }),
  Schema.Struct({
    status: Schema.Literal("failed"),
  }),
);

export const InventoryReservationSchema = Schema.Struct({
  reserved: Schema.Boolean,
  reservationId: Schema.optional(Schema.String),
});

export const ShippingResultSchema = Schema.Struct({
  trackingNumber: Schema.String,
  estimatedDelivery: Schema.String,
});

export const OrderResultSchema = Schema.Struct({
  orderId: Schema.String,
  status: Schema.Literal("completed", "failed"),
  transactionId: Schema.optional(Schema.String),
  trackingNumber: Schema.optional(Schema.String),
  failureReason: Schema.optional(Schema.String),
  errorCode: Schema.optional(Schema.String),
});
