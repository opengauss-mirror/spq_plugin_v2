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
 * distributed_execution_locks.h
 *	  Locking Infrastructure for distributed execution.
 *
 * Copyright (c) Citus Data, Inc.
 *-------------------------------------------------------------------------
 */

#ifndef DISTRIBUTED_EXECUTION_LOCKS_H
#define DISTRIBUTED_EXECUTION_LOCKS_H

#include "postgres.h"

#include "nodes/pg_list.h"
#include "storage/lock/lock.h"

#include "distributed/multi_physical_planner.h"

extern void AcquireExecutorShardLocksForExecution(RowModifyLevel modLevel,
                                                  List* taskList);
extern void AcquireExecutorShardLocksForRelationRowLockList(List* relationRowLockList);
extern bool RequiresConsistentSnapshot(Task* task);
extern void AcquireMetadataLocks(List* taskList);
extern void LockPartitionsInRelationList(List* relationIdList, LOCKMODE lockmode);
extern void LockPartitionRelations(Oid relationId, LOCKMODE lockMode);
extern void LockPartitionsForDistributedPlan(DistributedPlan* distributedPlan);

#endif /* DISTRIBUTED_EXECUTION_LOCKS_H */
