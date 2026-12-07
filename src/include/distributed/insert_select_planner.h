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
 * insert_select_planner.h
 *
 * Declarations for public functions and types related to planning
 * INSERT..SELECT commands.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef INSERT_SELECT_PLANNER_H
#define INSERT_SELECT_PLANNER_H

#include "postgres.h"

#include "nodes/execnodes.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"

#include "distributed/distributed_planner.h"
#include "distributed/multi_physical_planner.h"

extern bool InsertSelectIntoCitusTable(Query* query);
extern bool CheckInsertSelectQuery(Query* query);
extern bool InsertSelectIntoLocalTable(Query* query);
extern Query* ReorderInsertSelectTargetLists(Query* originalQuery,
                                             RangeTblEntry* insertRte,
                                             RangeTblEntry* subqueryRte);
extern void NonPushableInsertSelectExplainScan(ExtensiblePlanState* node, List* ancestors,
                                               struct ExplainState* es);
extern DistributedPlan* CreateInsertSelectPlan(
    uint64 planId, Query* originalQuery,
    PlannerRestrictionContext* plannerRestrictionContext, ParamListInfo boundParams);
extern DistributedPlan* CreateInsertSelectIntoLocalTablePlan(
    uint64 planId, Query* originalQuery, ParamListInfo boundParams,
    bool hasUnresolvedParams, PlannerRestrictionContext* plannerRestrictionContext);
extern char* InsertSelectResultIdPrefix(uint64 planId);
extern bool PlanningInsertSelect(void);
extern Query* WrapSubquery(Query* subquery);

#endif /* INSERT_SELECT_PLANNER_H */
