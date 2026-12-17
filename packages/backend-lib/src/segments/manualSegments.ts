import { WorkflowExecutionDescription } from "@temporalio/client";
import { WorkflowNotFoundError } from "@temporalio/common";
import { and, eq } from "drizzle-orm";

import { getPeriodsByComputedPropertyId } from "../computedProperties/periods";
import config from "../config";
import { db } from "../db";
import * as schema from "../db/schema";
import logger from "../logger";
import connectWorkflowClient from "../temporal/connectWorkflowClient";
import {
  ClearManualSegmentRequest,
  ComputedPropertyStepEnum,
  GetManualSegmentStatusRequest,
  GetManualSegmentStatusResponse,
  ManualSegmentProgress,
  ManualSegmentProgressStatus,
  ManualSegmentProgressStatusEnum,
  UpdateManualSegmentUsersRequest,
} from "../types";
import {
  enqueueManualSegmentOperation,
  generateManualSegmentWorkflowId,
  getManualSegmentProgressQuery,
  ManualSegmentOperation,
  ManualSegmentOperationTypeEnum,
  manualSegmentWorkflow,
  ManualSegmentWorkflowProgress,
} from "./manualSegmentWorkflow";

export async function updateManualSegmentUsers({
  workspaceId,
  segmentId,
  userIds,
  append = false,
  sync,
}: UpdateManualSegmentUsersRequest): Promise<void> {
  const temporalClient = await connectWorkflowClient();
  const manualSegmentOperation: ManualSegmentOperation = {
    type: append
      ? ManualSegmentOperationTypeEnum.Append
      : ManualSegmentOperationTypeEnum.Replace,
    userIds,
  };

  const handle = await temporalClient.signalWithStart(manualSegmentWorkflow, {
    workflowId: generateManualSegmentWorkflowId({
      workspaceId,
      segmentId,
    }),
    signal: enqueueManualSegmentOperation,
    signalArgs: [manualSegmentOperation],
    args: [
      {
        workspaceId,
        segmentId,
      },
    ],
    taskQueue: config().computedPropertiesTaskQueue,
  });

  if (sync) {
    await handle.result();
  }
}

export async function clearManualSegment({
  workspaceId,
  segmentId,
}: ClearManualSegmentRequest): Promise<void> {
  const temporalClient = await connectWorkflowClient();
  const manualSegmentOperation: ManualSegmentOperation = {
    type: ManualSegmentOperationTypeEnum.Clear,
  };

  const handle = await temporalClient.signalWithStart(manualSegmentWorkflow, {
    workflowId: generateManualSegmentWorkflowId({
      workspaceId,
      segmentId,
    }),
    signal: enqueueManualSegmentOperation,
    signalArgs: [manualSegmentOperation],
    args: [
      {
        workspaceId,
        segmentId,
      },
    ],
    taskQueue: config().computedPropertiesTaskQueue,
  });

  await handle.result();
}

function deepestErrorMessage(error: unknown): string {
  let current: unknown = error;
  let message = String(error);
  while (current instanceof Error) {
    message = current.message;
    current = current.cause;
  }
  return message;
}

// Reports the latest run of the segment's manual segment workflow. Running
// runs are queried for progress. Closed runs are not queried, because a query
// on a closed run replays its whole history on the worker.
async function getManualSegmentProgress({
  workspaceId,
  segmentId,
}: GetManualSegmentStatusRequest): Promise<ManualSegmentProgress | undefined> {
  const temporalClient = await connectWorkflowClient();
  const handle = temporalClient.getHandle<typeof manualSegmentWorkflow>(
    generateManualSegmentWorkflowId({
      workspaceId,
      segmentId,
    }),
  );
  let description: WorkflowExecutionDescription;
  try {
    description = await handle.describe();
  } catch (e) {
    if (e instanceof WorkflowNotFoundError) {
      return undefined;
    }
    throw e;
  }

  switch (description.status.name) {
    case "RUNNING": {
      let progress: ManualSegmentWorkflowProgress;
      try {
        progress = await handle.query(getManualSegmentProgressQuery);
      } catch (e) {
        // Runs started before the progress query existed.
        logger().debug(
          { err: e, workspaceId, segmentId },
          "Failed to query manual segment progress",
        );
        return { status: ManualSegmentProgressStatusEnum.Running };
      }
      let status: ManualSegmentProgressStatus =
        ManualSegmentProgressStatusEnum.Running;
      if (progress.failed) {
        status = ManualSegmentProgressStatusEnum.Failed;
      } else if (progress.done) {
        status = ManualSegmentProgressStatusEnum.Completed;
      }
      return {
        status,
        operationType: progress.operationType ?? undefined,
        total: progress.total,
        processed: progress.processed,
        queued: progress.queued,
      };
    }
    case "COMPLETED": {
      // Reading the result of a closed run doesn't replay it.
      const result = await handle.result();
      if (result.failed) {
        return {
          status: ManualSegmentProgressStatusEnum.Failed,
          error: "Manual segment update failed, see the server logs",
        };
      }
      return { status: ManualSegmentProgressStatusEnum.Completed };
    }
    case "FAILED": {
      let error = "Manual segment update failed";
      try {
        await handle.result();
      } catch (e) {
        error = deepestErrorMessage(e);
      }
      return { status: ManualSegmentProgressStatusEnum.Failed, error };
    }
    default:
      return {
        status: ManualSegmentProgressStatusEnum.Failed,
        error: `Manual segment update ${description.status.name.toLowerCase()}`,
      };
  }
}

export async function getManualSegmentStatus({
  workspaceId,
  segmentId,
}: GetManualSegmentStatusRequest): Promise<GetManualSegmentStatusResponse | null> {
  const [periods, segment, operation] = await Promise.all([
    getPeriodsByComputedPropertyId({
      workspaceId,
      step: ComputedPropertyStepEnum.ProcessAssignments,
      computedPropertyId: segmentId,
      computedPropertyType: "Segment",
    }),
    db().query.segment.findFirst({
      where: and(
        eq(schema.segment.workspaceId, workspaceId),
        eq(schema.segment.id, segmentId),
      ),
    }),
    getManualSegmentProgress({ workspaceId, segmentId }),
  ]);
  if (!segment) {
    return null;
  }
  const version = segment.definitionUpdatedAt.toString();
  const period = periods.get({
    computedPropertyId: segment.id,
    version,
  });
  return {
    lastComputedAt: period?.maxTo.toISOString() ?? null,
    operation,
  };
}
