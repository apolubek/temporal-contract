/**
 * Child workflow types + helpers used by `declareWorkflow`. Split out of
 * `workflow.ts` to keep that file focused on `declareWorkflow` and its
 * `WorkflowContext` type. Not part of the worker package's public exports.
 */
import type { AnyWorkflowDefinition, ContractDefinition } from "@temporal-contract/contract";
import {
  ChildWorkflowHandle,
  ChildWorkflowOptions,
  executeChild,
  startChild,
} from "@temporalio/workflow";
import { Effect, Either } from "effect";
import {
  ChildWorkflowCancelledError,
  ChildWorkflowError,
  ChildWorkflowNotFoundError,
} from "./errors.js";
import { classifyChildWorkflowError, formatChildWorkflowValidationMessage } from "./internal.js";
import type { ClientInferInput, ClientInferOutput, WorkerInferInput } from "./types.js";

/**
 * Options for starting a child workflow. `taskQueue` and `args` come from
 * the contract; everything else is forwarded to Temporal's
 * `startChild` / `executeChild`.
 */
export type TypedChildWorkflowOptions<
  TChildContract extends ContractDefinition,
  TChildWorkflowName extends keyof TChildContract["workflows"] & string,
> = Omit<ChildWorkflowOptions, "taskQueue" | "args"> & {
  args: ClientInferInput<TChildContract["workflows"][TChildWorkflowName]>;
};

/**
 * Typed handle for a child workflow with Effect pattern.
 */
export type TypedChildWorkflowHandle<TWorkflow extends AnyWorkflowDefinition> = {
  /**
   * Get child workflow result as an Effect.
   */
  result: () => Effect.Effect<
    ClientInferOutput<TWorkflow>,
    ChildWorkflowError | ChildWorkflowCancelledError
  >;

  /**
   * Child workflow ID.
   */
  workflowId: string;
};

async function validateChildWorkflowOutput<TChildWorkflow extends AnyWorkflowDefinition>(
  childDefinition: TChildWorkflow,
  result: unknown,
  childWorkflowName: string,
): Promise<Either.Either<ClientInferOutput<TChildWorkflow>, ChildWorkflowError>> {
  const outputResult = await childDefinition.output["~standard"].validate(result);
  if (outputResult.issues) {
    return Either.left(
      new ChildWorkflowError(
        formatChildWorkflowValidationMessage(childWorkflowName, "output", outputResult.issues),
      ),
    );
  }
  return Either.right(outputResult.value as ClientInferOutput<TChildWorkflow>);
}

async function getAndValidateChildWorkflow<
  TChildContract extends ContractDefinition,
  TChildWorkflowName extends keyof TChildContract["workflows"] & string,
>(
  childContract: TChildContract,
  childWorkflowName: TChildWorkflowName,
  args: unknown,
): Promise<
  Either.Either<
    {
      definition: TChildContract["workflows"][TChildWorkflowName];
      validatedInput: WorkerInferInput<TChildContract["workflows"][TChildWorkflowName]>;
      taskQueue: string;
    },
    ChildWorkflowError
  >
> {
  const childDefinition = childContract.workflows[childWorkflowName];

  if (!childDefinition) {
    return Either.left(
      new ChildWorkflowNotFoundError(
        childWorkflowName,
        Object.keys(childContract.workflows) as string[],
      ),
    );
  }

  const inputResult = await childDefinition.input["~standard"].validate(args);
  if (inputResult.issues) {
    return Either.left(
      new ChildWorkflowError(
        formatChildWorkflowValidationMessage(childWorkflowName, "input", inputResult.issues),
      ),
    );
  }

  const validatedInput = inputResult.value as WorkerInferInput<
    TChildContract["workflows"][TChildWorkflowName]
  >;

  return Either.right({
    definition: childDefinition as TChildContract["workflows"][TChildWorkflowName],
    validatedInput,
    taskQueue: childContract.taskQueue,
  });
}

function createTypedChildHandle<TChildWorkflow extends AnyWorkflowDefinition>(
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  handle: ChildWorkflowHandle<any>,
  childDefinition: TChildWorkflow,
  childWorkflowName: string,
): TypedChildWorkflowHandle<TChildWorkflow> {
  return {
    workflowId: handle.workflowId,
    result: (): Effect.Effect<
      ClientInferOutput<TChildWorkflow>,
      ChildWorkflowError | ChildWorkflowCancelledError
    > => {
      return Effect.tryPromise({
        try: async () => {
          const raw = await handle.result();
          const validated = await validateChildWorkflowOutput(
            childDefinition,
            raw,
            childWorkflowName,
          );
          if (Either.isLeft(validated)) {
            throw validated.left;
          }
          return validated.right;
        },
        catch: (error) => {
          // Re-surface typed errors thrown from inside the try block as-is.
          if (error instanceof ChildWorkflowError || error instanceof ChildWorkflowCancelledError) {
            return error;
          }
          return classifyChildWorkflowError("result", error, childWorkflowName);
        },
      });
    },
  };
}

export function createStartChildWorkflow<
  TChildContract extends ContractDefinition,
  TChildWorkflowName extends keyof TChildContract["workflows"] & string,
>(
  childContract: TChildContract,
  childWorkflowName: TChildWorkflowName,
  options: TypedChildWorkflowOptions<TChildContract, TChildWorkflowName>,
): Effect.Effect<
  TypedChildWorkflowHandle<TChildContract["workflows"][TChildWorkflowName]>,
  ChildWorkflowError | ChildWorkflowCancelledError | ChildWorkflowNotFoundError
> {
  type Ok = TypedChildWorkflowHandle<TChildContract["workflows"][TChildWorkflowName]>;
  return Effect.tryPromise({
    try: async (): Promise<Ok> => {
      const validationResult = await getAndValidateChildWorkflow(
        childContract,
        childWorkflowName,
        options.args,
      );

      if (Either.isLeft(validationResult)) {
        throw validationResult.left;
      }

      const { definition: childDefinition, validatedInput, taskQueue } = validationResult.right;

      const { args: _args, ...temporalOptions } = options;
      const handle = await startChild(childWorkflowName, {
        ...temporalOptions,
        taskQueue,
        args: [validatedInput],
      });

      return createTypedChildHandle(handle, childDefinition, childWorkflowName) as Ok;
    },
    catch: (error) => {
      if (
        error instanceof ChildWorkflowError ||
        error instanceof ChildWorkflowCancelledError ||
        error instanceof ChildWorkflowNotFoundError
      ) {
        return error;
      }
      return classifyChildWorkflowError("startChild", error, String(childWorkflowName));
    },
  });
}

export function createExecuteChildWorkflow<
  TChildContract extends ContractDefinition,
  TChildWorkflowName extends keyof TChildContract["workflows"] & string,
>(
  childContract: TChildContract,
  childWorkflowName: TChildWorkflowName,
  options: TypedChildWorkflowOptions<TChildContract, TChildWorkflowName>,
): Effect.Effect<
  ClientInferOutput<TChildContract["workflows"][TChildWorkflowName]>,
  ChildWorkflowError | ChildWorkflowCancelledError | ChildWorkflowNotFoundError
> {
  type Ok = ClientInferOutput<TChildContract["workflows"][TChildWorkflowName]>;
  return Effect.tryPromise({
    try: async (): Promise<Ok> => {
      const validationResult = await getAndValidateChildWorkflow(
        childContract,
        childWorkflowName,
        options.args,
      );

      if (Either.isLeft(validationResult)) {
        throw validationResult.left;
      }

      const { definition: childDefinition, validatedInput, taskQueue } = validationResult.right;

      const { args: _args, ...temporalOptions } = options;
      const result = await executeChild(childWorkflowName, {
        ...temporalOptions,
        taskQueue,
        args: [validatedInput],
      });

      const outputValidationResult = await validateChildWorkflowOutput(
        childDefinition,
        result,
        childWorkflowName,
      );

      if (Either.isLeft(outputValidationResult)) {
        throw outputValidationResult.left;
      }

      return outputValidationResult.right as Ok;
    },
    catch: (error) => {
      if (
        error instanceof ChildWorkflowError ||
        error instanceof ChildWorkflowCancelledError ||
        error instanceof ChildWorkflowNotFoundError
      ) {
        return error;
      }
      return classifyChildWorkflowError("executeChild", error, String(childWorkflowName));
    },
  });
}
