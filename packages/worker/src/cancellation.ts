/**
 * Typed wrappers around Temporal's `CancellationScope` so workflows can
 * opt into cancellation control without reaching for
 * `@temporalio/workflow` directly. The wrappers fold cancellation into
 * the same `Effect.Effect<T, E>` shape used elsewhere in the worker
 * context — callers branch on `WorkflowCancelledError` instead of
 * catching `CancelledFailure`.
 *
 * Non-cancellation errors thrown inside the scope are wrapped in a
 * {@link WorkflowScopeError} (with the original error preserved on
 * `cause`) and surfaced on the same failure channel. Together with
 * `WorkflowCancelledError` this makes the failure modes exhaustive —
 * nothing escapes as an unhandled rejection.
 */
import { CancellationScope, isCancellation } from "@temporalio/workflow";
import { Effect } from "effect";
import { WorkflowCancelledError, WorkflowScopeError } from "./errors.js";

/**
 * Run `fn` inside a cancellable Temporal scope. If the workflow (or an
 * ancestor scope) is cancelled while the function is in flight, the
 * resulting Effect fails with `WorkflowCancelledError`, letting callers
 * handle cancellation explicitly — typically to perform a graceful exit
 * from the current step.
 *
 * Non-cancellation errors thrown by `fn` fail with
 * `WorkflowScopeError` (with the original error on `cause`) so domain
 * failures surface on the same typed error channel rather than leaking
 * as unhandled rejections.
 *
 * @example
 * ```ts
 * const result = await Effect.runPromise(
 *   Effect.either(context.cancellableScope(async () => {
 *     return await context.activities.processStep(...);
 *   }))
 * );
 *
 * if (Either.isLeft(result)) {
 *   if (result.left instanceof WorkflowCancelledError) {
 *     // graceful exit
 *   } else {
 *     // result.left instanceof WorkflowScopeError — domain failure on `cause`
 *   }
 * }
 * ```
 */
export function cancellableScope<T>(
  fn: () => T | Promise<T>,
): Effect.Effect<T, WorkflowCancelledError | WorkflowScopeError> {
  return Effect.tryPromise({
    try: () => CancellationScope.cancellable(async () => fn()),
    catch: (error) => {
      if (isCancellation(error)) {
        return new WorkflowCancelledError(error);
      }
      return new WorkflowScopeError(error);
    },
  });
}

/**
 * Run `fn` inside a non-cancellable Temporal scope. Cancellation requests
 * from outside the scope are ignored for its duration — the idiomatic way
 * to perform cleanup that must not be interrupted (e.g. releasing a
 * resource after a graceful shutdown).
 *
 * Mirrors `cancellableScope`'s `Effect.Effect<T, E>` shape for symmetry;
 * the `WorkflowCancelledError` branch only triggers when cancellation is
 * raised from inside the scope (rare). Non-cancellation errors surface as
 * `WorkflowScopeError`.
 *
 * @example
 * ```ts
 * await Effect.runPromise(context.nonCancellableScope(async () => {
 *   await context.activities.releaseResources(...);
 * }));
 * ```
 */
export function nonCancellableScope<T>(
  fn: () => T | Promise<T>,
): Effect.Effect<T, WorkflowCancelledError | WorkflowScopeError> {
  return Effect.tryPromise({
    try: () => CancellationScope.nonCancellable(async () => fn()),
    catch: (error) => {
      if (isCancellation(error)) {
        return new WorkflowCancelledError(error);
      }
      return new WorkflowScopeError(error);
    },
  });
}
