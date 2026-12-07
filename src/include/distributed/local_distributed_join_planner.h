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
 * local_distributed_join_planner.h
 *
 * Declarations for functions to handle local-distributed table joins.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef LOCAL_DISTRIBUTED_JOIN_PLANNER_H
#define LOCAL_DISTRIBUTED_JOIN_PLANNER_H

#include "postgres.h"

#include "distributed/recursive_planning.h"

/* managed via guc.c */
typedef enum {
    LOCAL_JOIN_POLICY_NEVER = 0,
    LOCAL_JOIN_POLICY_PREFER_LOCAL = 1,
    LOCAL_JOIN_POLICY_PREFER_DISTRIBUTED = 2,
    LOCAL_JOIN_POLICY_AUTO = 3,
} LocalJoinPolicy;

extern bool ShouldConvertLocalTableJoinsToSubqueries(List* rangeTableList);
extern void RecursivelyPlanLocalTableJoins(Query* query,
                                           RecursivePlanningContext* context);
extern List* RequiredAttrNumbersForRelation(
    RangeTblEntry* relationRte, PlannerRestrictionContext* plannerRestrictionContext);
extern List* RequiredAttrNumbersForRelationInternal(Query* queryToProcess, int rteIndex);

#endif /* LOCAL_DISTRIBUTED_JOIN_PLANNER_H */
