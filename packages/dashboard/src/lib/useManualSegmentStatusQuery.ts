import {
  useQuery,
  UseQueryOptions,
  UseQueryResult,
} from "@tanstack/react-query";
import axios from "axios";
import { unwrap } from "isomorphic-lib/src/resultHandling/resultUtils";
import { schemaValidateWithErr } from "isomorphic-lib/src/resultHandling/schemaValidation";
import {
  CompletionStatus,
  GetManualSegmentStatusRequest,
  GetManualSegmentStatusResponse,
} from "isomorphic-lib/src/types";

import { useAppStorePick } from "./appStore";
import { useAuthHeaders, useBaseApiUrl } from "./authModeProvider";

export const MANUAL_SEGMENT_STATUS_QUERY_KEY = "manualSegmentStatus";

export type ManualSegmentStatusQueryKey = readonly [
  typeof MANUAL_SEGMENT_STATUS_QUERY_KEY,
  string | null, // workspaceId
  string, // segmentId
];

// null when the segment hasn't been saved yet.
type ManualSegmentStatusData = GetManualSegmentStatusResponse | null;

export type UseManualSegmentStatusQueryOptions = Omit<
  UseQueryOptions<
    ManualSegmentStatusData,
    Error,
    ManualSegmentStatusData,
    ManualSegmentStatusQueryKey
  >,
  "queryKey" | "queryFn"
>;

export function useManualSegmentStatusQuery(
  segmentId: string,
  options?: UseManualSegmentStatusQueryOptions,
): UseQueryResult<ManualSegmentStatusData> {
  const { workspace } = useAppStorePick(["workspace"]);
  const authHeaders = useAuthHeaders();
  const baseApiUrl = useBaseApiUrl();

  const queryKey: ManualSegmentStatusQueryKey = [
    MANUAL_SEGMENT_STATUS_QUERY_KEY,
    workspace.type === CompletionStatus.Successful ? workspace.value.id : null,
    segmentId,
  ];

  const queryFn = async (): Promise<ManualSegmentStatusData> => {
    if (workspace.type !== CompletionStatus.Successful) {
      throw new Error("Workspace not available");
    }
    const params: GetManualSegmentStatusRequest = {
      workspaceId: workspace.value.id,
      segmentId,
    };
    try {
      const response = await axios.get<GetManualSegmentStatusResponse>(
        `${baseApiUrl}/segments/manual-segment/status`,
        {
          params,
          headers: authHeaders,
        },
      );
      return unwrap(
        schemaValidateWithErr(response.data, GetManualSegmentStatusResponse),
      );
    } catch (error) {
      if (axios.isAxiosError(error) && error.response?.status === 404) {
        return null;
      }
      throw error;
    }
  };

  return useQuery<
    ManualSegmentStatusData,
    Error,
    ManualSegmentStatusData,
    ManualSegmentStatusQueryKey
  >({
    queryKey,
    queryFn,
    enabled: workspace.type === CompletionStatus.Successful,
    ...options,
  });
}
