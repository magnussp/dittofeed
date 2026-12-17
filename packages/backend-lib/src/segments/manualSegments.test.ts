/**
 * @group temporal
 */
import { TestWorkflowEnvironment } from "@temporalio/testing";
import { Worker } from "@temporalio/worker";
import { randomUUID } from "crypto";
import { unwrap } from "isomorphic-lib/src/resultHandling/resultUtils";
import { getNewManualSegmentVersion } from "isomorphic-lib/src/segments";

import { createWorker } from "../../test/temporal";
import { insert } from "../db";
import * as schema from "../db/schema";
import {
  ManualSegmentProgressStatusEnum,
  SegmentDefinition,
  SegmentNodeType,
  UserPropertyDefinitionType,
  Workspace,
} from "../types";
import { createWorkspace } from "../workspaces/createWorkspace";
import { getManualSegmentStatus } from "./manualSegments";
import {
  enqueueManualSegmentOperation,
  generateManualSegmentWorkflowId,
  ManualSegmentOperationTypeEnum,
  manualSegmentWorkflow,
} from "./manualSegmentWorkflow";

let testEnv: TestWorkflowEnvironment;

jest.mock("../temporal/connectWorkflowClient", () => ({
  __esModule: true,
  default: () => Promise.resolve(testEnv.client.workflow),
}));

jest.setTimeout(30000);

describe("getManualSegmentStatus", () => {
  let workspace: Workspace;
  let worker: Worker;
  let workerRunPromise: Promise<void> | null = null;

  beforeAll(async () => {
    testEnv = await TestWorkflowEnvironment.createTimeSkipping();
  });

  afterAll(async () => {
    await testEnv.teardown();
  });

  beforeEach(async () => {
    workspace = unwrap(
      await createWorkspace({
        name: randomUUID(),
      }),
    );
    unwrap(
      await insert({
        table: schema.userProperty,
        values: {
          workspaceId: workspace.id,
          name: "id",
          definition: {
            type: UserPropertyDefinitionType.Id,
          },
        },
      }),
    );
    worker = await createWorker({
      testEnv,
      buildId: workspace.id,
    });
    workerRunPromise = worker.run();
  });

  afterEach(async () => {
    worker.shutdown();
    if (workerRunPromise) {
      await workerRunPromise;
    }
  });

  async function insertSegment(definition: SegmentDefinition) {
    const segmentId = randomUUID();
    unwrap(
      await insert({
        table: schema.segment,
        values: {
          id: segmentId,
          workspaceId: workspace.id,
          name: randomUUID(),
          definition,
        },
      }),
    );
    return segmentId;
  }

  async function runAppend(segmentId: string, userIds: string[]) {
    const handle = await testEnv.client.workflow.signalWithStart(
      manualSegmentWorkflow,
      {
        workflowId: generateManualSegmentWorkflowId({
          workspaceId: workspace.id,
          segmentId,
        }),
        taskQueue: "default",
        signal: enqueueManualSegmentOperation,
        args: [
          {
            workspaceId: workspace.id,
            segmentId,
          },
        ],
        signalArgs: [
          {
            type: ManualSegmentOperationTypeEnum.Append,
            userIds,
          },
        ],
      },
    );
    await handle.result();
  }

  it("reports no operation before the first upload", async () => {
    const segmentId = await insertSegment({
      entryNode: {
        id: "1",
        type: SegmentNodeType.Manual,
        version: getNewManualSegmentVersion(await testEnv.currentTimeMs()),
      },
      nodes: [],
    });
    const status = await getManualSegmentStatus({
      workspaceId: workspace.id,
      segmentId,
    });
    expect(status?.operation).toBeUndefined();
  });

  it("reports a completed upload", async () => {
    const segmentId = await insertSegment({
      entryNode: {
        id: "1",
        type: SegmentNodeType.Manual,
        version: getNewManualSegmentVersion(await testEnv.currentTimeMs()),
      },
      nodes: [],
    });
    await runAppend(segmentId, ["1", "2"]);
    const status = await getManualSegmentStatus({
      workspaceId: workspace.id,
      segmentId,
    });
    expect(status?.operation).toEqual({
      status: ManualSegmentProgressStatusEnum.Completed,
    });
  });

  it("reports a failed upload", async () => {
    // The append activity returns false for a segment without a manual entry
    // node, which stops the workflow.
    const segmentId = await insertSegment({
      entryNode: {
        id: "1",
        type: SegmentNodeType.Everyone,
      },
      nodes: [],
    });
    await runAppend(segmentId, ["1"]);
    const status = await getManualSegmentStatus({
      workspaceId: workspace.id,
      segmentId,
    });
    expect(status?.operation?.status).toEqual(
      ManualSegmentProgressStatusEnum.Failed,
    );
    expect(status?.operation?.error).toBeTruthy();
  });
});
