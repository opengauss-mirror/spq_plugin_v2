/*
 * Copyright (c) 2025 Huawei Technologies Co., Ltd.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published
 * by the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

/*-------------------------------------------------------------------------
 *
 * shard_transfer.h
 *	  Code used to move shards around.
 *
 * Copyright (c) Citus Data, Inc.
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "nodes/pg_list.h"

#include "distributed/shard_rebalancer.h"

extern "C" Datum spq_move_shard_placement(PG_FUNCTION_ARGS);
extern "C" Datum spq_move_shard_placement_with_nodeid(PG_FUNCTION_ARGS);

typedef enum {
    SHARD_TRANSFER_INVALID_FIRST = 0,
    SHARD_TRANSFER_MOVE = 1,
    SHARD_TRANSFER_COPY = 2
} ShardTransferType;

extern void TransferShards(int64 shardId, char* sourceNodeName, int32 sourceNodePort,
                           char* targetNodeName, int32 targetNodePort,
                           char shardReplicationMode, ShardTransferType transferType);
extern uint64 ShardListSizeInBytes(List* colocatedShardList, char* workerNodeName,
                                   uint32 workerNodePort);
extern void ErrorIfMoveUnsupportedTableType(Oid relationId);
extern void CopyShardsToNode(WorkerNode* sourceNode, WorkerNode* targetNode,
                             List* shardIntervalList, char* snapshotName);
extern void VerifyTablesHaveReplicaIdentity(List* colocatedTableList);
extern bool RelationCanPublishAllModifications(Oid relationId);
extern void UpdatePlacementUpdateStatusForShardIntervalList(List* shardIntervalList,
                                                            char* sourceName,
                                                            int sourcePort,
                                                            PlacementUpdateStatus status);
extern void InsertDeferredDropCleanupRecordsForShards(List* shardIntervalList);
extern void InsertCleanupRecordsForShardPlacementsOnNode(List* shardIntervalList,
                                                         int32 groupId);
