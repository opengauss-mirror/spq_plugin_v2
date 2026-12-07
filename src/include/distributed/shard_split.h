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
 * shard_split.h
 *
 * API for shard splits.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef SHARDSPLIT_H_
#define SHARDSPLIT_H_

#include "distributed/utils/distribution_column_map.h"
#include "distributed/hash_helpers.h"

/* Split Modes supported by Shard Split API */
typedef enum SplitMode {
    BLOCKING_SPLIT = 0,
    NON_BLOCKING_SPLIT = 1,
    AUTO_SPLIT = 2
} SplitMode;

/*
 * User Scenario calling Split Shard API.
 * The 'SplitOperation' type is used to customize info/error messages based on user
 * scenario.
 */
typedef enum SplitOperation {
    SHARD_SPLIT_API = 0,
    CREATE_DISTRIBUTED_TABLE
} SplitOperation;

/*
 * NodeAndOwner should be used as a key for structs that should be hashed by a
 * combination of node and owner.
 */
typedef struct NodeAndOwner {
    uint32_t nodeId;
    Oid tableOwnerId;
} NodeAndOwner;
assert_valid_hash_key2(NodeAndOwner, nodeId, tableOwnerId);

/*
 * SplitShard API to split a given shard (or shard group) using split mode and
 * specified split points to a set of destination nodes.
 */
extern void SplitShard(SplitMode splitMode, SplitOperation splitOperation,
                       uint64 shardIdToSplit, List* shardSplitPointsList,
                       List* nodeIdsForPlacementList,
                       DistributionColumnMap* distributionColumnOverrides,
                       List* colocatedShardIntervalList, uint32 targetColocationId);

extern SplitMode LookupSplitMode(Oid shardTransferModeOid);

extern void ErrorIfMultipleNonblockingMoveSplitInTheSameTransaction(void);
extern void ConflictWithIsolationTestingBeforeCopy(void);
extern void ConflictWithIsolationTestingAfterCopy(void);
#endif /* SHARDSPLIT_H_ */
