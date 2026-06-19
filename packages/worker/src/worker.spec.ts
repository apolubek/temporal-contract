import { describe, expect, it, vi, beforeEach } from "vitest";
import { Schema } from "effect";
import type { ContractDefinition } from "@temporal-contract/contract";
import { createWorker, workflowsPathFromURL } from "./worker.js";
import { NativeConnection, Worker } from "@temporalio/worker";

const ss = Schema.standardSchemaV1;

// Mock @temporalio/worker
vi.mock("@temporalio/worker", () => ({
  NativeConnection: {
    connect: vi.fn(),
  },
  Worker: {
    create: vi.fn(),
  },
}));

describe("Worker Entry Point", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  describe("createWorker", () => {
    it("should create a worker with contract task queue", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {
          testWorkflow: {
            input: ss(Schema.Struct({ value: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
      } satisfies ContractDefinition;

      const mockConnection = { close: vi.fn() } as unknown as NativeConnection;
      const mockWorker = { run: vi.fn() } as unknown as Worker;

      vi.mocked(Worker.create).mockResolvedValue(mockWorker);

      // WHEN
      const worker = await createWorker({
        contract,
        connection: mockConnection,
        workflowsPath: "/path/to/workflows",
        activities: {},
      });

      // THEN
      expect(Worker.create).toHaveBeenCalledWith(
        expect.objectContaining({
          connection: mockConnection,
          taskQueue: "test-queue",
          workflowsPath: "/path/to/workflows",
          activities: {},
        }),
      );
      expect(worker).toBe(mockWorker);
    });

    it("should use provided connection", async () => {
      // GIVEN
      const contract = {
        taskQueue: "my-queue",
        workflows: {
          testWorkflow: {
            input: ss(Schema.Struct({ value: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
      } satisfies ContractDefinition;

      const existingConnection = { close: vi.fn() } as unknown as NativeConnection;
      const mockWorker = { run: vi.fn() } as unknown as Worker;

      vi.mocked(Worker.create).mockResolvedValue(mockWorker);

      // WHEN
      const worker = await createWorker({
        contract,
        connection: existingConnection,
        workflowsPath: "/path/to/workflows",
        activities: {},
      });

      // THEN
      expect(Worker.create).toHaveBeenCalledWith(
        expect.objectContaining({
          connection: existingConnection,
          taskQueue: "my-queue",
          workflowsPath: "/path/to/workflows",
          activities: {},
        }),
      );
      expect(worker).toBe(mockWorker);
    });

    it("should pass through other worker options", async () => {
      // GIVEN
      const contract = {
        taskQueue: "test-queue",
        workflows: {
          testWorkflow: {
            input: ss(Schema.Struct({ value: Schema.String })),
            output: ss(Schema.Struct({ result: Schema.String })),
          },
        },
      } satisfies ContractDefinition;

      const mockConnection = { close: vi.fn() } as unknown as NativeConnection;
      const mockWorker = { run: vi.fn() } as unknown as Worker;

      vi.mocked(Worker.create).mockResolvedValue(mockWorker);

      // WHEN
      await createWorker({
        contract,
        connection: mockConnection,
        workflowsPath: "/path/to/workflows",
        activities: {},
        namespace: "custom-namespace",
      });

      // THEN
      expect(Worker.create).toHaveBeenCalledWith(
        expect.objectContaining({
          connection: mockConnection,
          taskQueue: "test-queue",
          workflowsPath: "/path/to/workflows",
          activities: {},
          namespace: "custom-namespace",
        }),
      );
    });
  });

  describe("workflowsPathFromURL", () => {
    it("should resolve a relative .js path against the base URL", () => {
      const baseURL = "file:///home/user/project/worker.js";
      const relativePath = "./workflows.js";

      const result = workflowsPathFromURL(baseURL, relativePath);

      expect(result).toContain("workflows");
      expect(result).toContain(".js");
    });

    it("should resolve a relative .ts path against the base URL", () => {
      const baseURL = "file:///home/user/project/worker.ts";
      const relativePath = "./workflows.ts";

      const result = workflowsPathFromURL(baseURL, relativePath);

      expect(result).toContain("workflows");
      expect(result).toContain(".ts");
    });

    it("should resolve path without extension when caller omits it", () => {
      const baseURL = "file:///home/user/project/worker.js";
      const relativePath = "./workflows";

      const result = workflowsPathFromURL(baseURL, relativePath);

      expect(result).toBe("/home/user/project/workflows");
    });
  });
});
