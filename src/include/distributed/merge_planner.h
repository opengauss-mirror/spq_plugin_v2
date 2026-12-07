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
 * merge_planner.h
 *
 * Declarations for public functions and types related to router planning.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef MERGE_PLANNER_H
#define MERGE_PLANNER_H

#include "c.h"

#include "nodes/parsenodes.h"

#include "distributed/distributed_planner.h"
#include "distributed/errormessage.h"
#include "distributed/multi_physical_planner.h"

extern DistributedPlan* CreateMergePlan(
    uint64 planId, Query* originalQuery, Query* query,
    PlannerRestrictionContext* plannerRestrictionContext, ParamListInfo boundParams);
extern bool IsLocalTableModification(Oid targetRelationId, Query* query, uint64 shardId,
                                     RTEListProperties* rteProperties);
extern void NonPushableMergeCommandExplainScan(ExtensiblePlanState* node, List* ancestors,
                                               struct ExplainState* es);
extern Var* FetchAndValidateInsertVarIfExists(Oid targetRelationId, Query* query);
extern RangeTblEntry* ExtractMergeSourceRangeTableEntry(Query* query, bool joinSourceOk);
extern FromExpr* GetMergeJoinTree(Query* mergeQuery);

#endif /* MERGE_PLANNER_H */
