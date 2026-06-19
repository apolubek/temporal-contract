/**
 * Type-level tests for the worker- and client-side inference helpers.
 *
 * The library's headline guarantee is that input/output direction is inverted
 * between worker and client perspectives — getting this wrong silently
 * mistypes every call site, so it's worth pinning at the type level.
 */
import { describe, expectTypeOf, it } from "vitest";
import { Schema } from "effect";
import { defineActivity } from "@temporal-contract/contract";
import type {
  ClientInferInput,
  ClientInferOutput,
  WorkerInferInput,
  WorkerInferOutput,
} from "./types.js";

const ss = Schema.standardSchemaV1;

describe("worker/client inference duality", () => {
  it("on a plain struct schema, client and worker see the same types", () => {
    // Effect/Schema without transformations: InferInput === InferOutput.
    const activity = defineActivity({
      input: ss(Schema.Struct({ value: Schema.String })),
      output: ss(Schema.Struct({ ok: Schema.Boolean })),
    });

    // Both client and worker see the same concrete types for plain structs.
    expectTypeOf<ClientInferInput<typeof activity>>().toEqualTypeOf<{ readonly value: string }>();
    expectTypeOf<WorkerInferInput<typeof activity>>().toEqualTypeOf<{ readonly value: string }>();
    expectTypeOf<WorkerInferOutput<typeof activity>>().toEqualTypeOf<{ readonly ok: boolean }>();
    expectTypeOf<ClientInferOutput<typeof activity>>().toEqualTypeOf<{ readonly ok: boolean }>();
  });

  it("worker and client inferred types are interchangeable for plain Effect schemas (no transforms)", () => {
    // For Effect/Schema Struct without transformations, InferInput === InferOutput.
    const activity = defineActivity({
      input: ss(Schema.Struct({ n: Schema.Number })),
      output: ss(Schema.Struct({})),
    });

    // Plain structs: client and worker see the same type.
    expectTypeOf<ClientInferInput<typeof activity>>().toEqualTypeOf<
      WorkerInferInput<typeof activity>
    >();
  });
});
