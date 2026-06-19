/**
 * Internal Effect-based helper for `@temporal-contract/client`.
 *
 * Exported from the package's public surface under a deliberately-internal-
 * looking name so users don't import it by accident — there is no semver
 * guarantee on this entry point.
 */
import { Effect } from "effect";

/**
 * Wrap an `Effect<T, E>` with defect-catching so unexpected throws (sync
 * errors, rejected promises inside the Effect) are routed through
 * `mapDefect` into the typed error channel instead of escaping as unhandled
 * defects.
 *
 * This is the Effect equivalent of `_internal_makeResultAsync`.
 *
 * @internal — exported under `_internal_runEffect` for use by the sibling
 * client package. Not part of the public API.
 */
export function _internal_runEffect<T, E, F>(
  effect: Effect.Effect<T, E>,
  mapDefect: (defect: unknown) => F,
): Effect.Effect<T, E | F> {
  return effect.pipe(Effect.catchAllDefect((defect) => Effect.fail(mapDefect(defect))));
}
