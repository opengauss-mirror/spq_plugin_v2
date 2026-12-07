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
 * combine_query_planner.h
 *	  Function declarations for building planned statements; these statements
 *	  are then executed on the coordinator node.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef COMBINE_QUERY_PLANNER_H
#define COMBINE_QUERY_PLANNER_H

#include "lib/stringinfo.h"
#include "nodes/parsenodes.h"
#include "nodes/relation.h"
#include "nodes/plannodes.h"

/* Function declarations for building local plans on the coordinator node */
struct DistributedPlan;
struct ExtensiblePlan;
extern Path* CreateCitusCustomScanPath(PlannerInfo* root, RelOptInfo* relOptInfo,
                                       Index restrictionIndex, RangeTblEntry* rte,
                                       ExtensiblePlan* remoteScan);
extern PlannedStmt* PlanCombineQuery(struct DistributedPlan* distributedPlan,
                                     struct ExtensiblePlan* dataScan);
extern bool FindCitusExtradataContainerRTE(Node* node, RangeTblEntry** result);

#endif /* COMBINE_QUERY_PLANNER_H */
