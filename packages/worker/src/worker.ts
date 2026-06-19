// Entry point for worker creation utilities
import { ContractDefinition } from "@temporal-contract/contract";
import { Worker, WorkerOptions } from "@temporalio/worker";
import { fileURLToPath } from "node:url";
import type { ActivitiesHandler } from "./activity.js";
import { EffectSandboxPlugin } from "./effect-sandbox-plugin.js";

export { EffectSandboxPlugin } from "./effect-sandbox-plugin.js";

/**
 * Options for creating a Temporal worker
 */
export type CreateWorkerOptions<TContract extends ContractDefinition> = Omit<
  WorkerOptions,
  "activities" | "taskQueue"
> & {
  /**
   * The contract definition for this worker
   */
  contract: TContract;

  /**
   * Activities handler for this worker
   */
  activities: ActivitiesHandler<TContract>;
};

/**
 * Create a typed Temporal worker with contract-based configuration
 *
 * This helper simplifies worker creation by:
 * - Using the contract's task queue automatically
 * - Providing type-safe configuration
 *
 * @example
 * ```ts
 * import { NativeConnection } from '@temporalio/worker';
 * import { createWorker } from '@temporal-contract/worker/worker';
 * import { activities } from './activities';
 * import myContract from './contract';
 *
 * const connection = await NativeConnection.connect({
 *   address: 'localhost:7233',
 * });
 *
 * const worker = await createWorker({
 *   contract: myContract,
 *   connection,
 *   workflowsPath: require.resolve('./workflows'),
 *   activities,
 * });
 *
 * await worker.run();
 * ```
 */
export async function createWorker<TContract extends ContractDefinition>(
  options: CreateWorkerOptions<TContract>,
): Promise<Worker> {
  const { contract, activities, bundlerOptions, ...workerOptions } = options;

  // Compose webpack hooks: append EffectSandboxPlugin (rewrites
  // `Error.stackTraceLimit` assignments in the bundled workflow JS so the
  // Temporal sandbox doesn't reject Effect's module-init at load) after any
  // caller-supplied hook. Effect's runtime mutates `Error.stackTraceLimit`,
  // which the sandbox freezes; this plugin makes the assignment a no-op
  // inside the sandbox without altering Effect's source.
  const userWebpackHook = bundlerOptions?.webpackConfigHook;
  const mergedBundlerOptions = {
    ...bundlerOptions,
    webpackConfigHook: (config: Parameters<NonNullable<typeof userWebpackHook>>[0]) => {
      const next = userWebpackHook ? userWebpackHook(config) : config;
      next.plugins = next.plugins ?? [];
      next.plugins.push(new EffectSandboxPlugin());
      return next;
    },
  };

  return await Worker.create({
    ...workerOptions,
    activities,
    taskQueue: contract.taskQueue,
    bundlerOptions: mergedBundlerOptions,
  });
}

/**
 * Helper to resolve a workflow file path relative to the current module's URL.
 *
 * Useful when using ES modules (`import.meta.url`) to locate workflow files.
 * The `relativePath` should include the file extension explicitly (e.g. `./workflows.js`)
 * to ensure the resolved path is unambiguous in both source and built contexts.
 *
 * @param baseURL - The base URL to resolve from, typically `import.meta.url`
 * @param relativePath - Relative path to the workflows file, **including extension**
 *
 * @example
 * ```ts
 * import { workflowsPathFromURL } from '@temporal-contract/worker/worker';
 *
 * const worker = await createWorker({
 *   contract: myContract,
 *   connection,
 *   // Include the extension explicitly to work in both source (.ts) and build (.js) contexts
 *   workflowsPath: workflowsPathFromURL(import.meta.url, './workflows.js'),
 *   activities,
 * });
 * ```
 */
export function workflowsPathFromURL(baseURL: string, relativePath: string): string {
  return fileURLToPath(new URL(relativePath, baseURL));
}
