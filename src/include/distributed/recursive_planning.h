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
 * recursive_planning.h
 *	  General Citus planner code.
 *
 * Copyright (c) Citus Data, Inc.
 *-------------------------------------------------------------------------
 */

#ifndef RECURSIVE_PLANNING_H
#define RECURSIVE_PLANNING_H

#include "nodes/relation.h"
#include "nodes/pg_list.h"
#include "nodes/primnodes.h"

#include "pg_version_constants.h"

#include "distributed/errormessage.h"
#include "distributed/log_utils.h"
#include "distributed/relation_restriction_equivalence.h"

typedef struct RecursivePlanningContextInternal RecursivePlanningContext;

typedef struct RangeTblEntryIndex {
    RangeTblEntry* rangeTableEntry;
    Index rteIndex;
} RangeTblEntryIndex;

extern PlannerRestrictionContext* GetPlannerRestrictionContext(
    RecursivePlanningContext* recursivePlanningContext);
extern List* GenerateSubplansForSubqueriesAndCTEs(
    uint64 planId, Query* originalQuery,
    PlannerRestrictionContext* plannerRestrictionContext);
extern char* GenerateResultId(uint64 planId, uint32 subPlanId);
extern Query* BuildSubPlanResultQuery(List* targetEntryList, List* columnAliasList,
                                      char* resultId);
extern Query* BuildReadIntermediateResultsArrayQuery(List* targetEntryList,
                                                     List* columnAliasList,
                                                     List* resultIdList,
                                                     bool useBinaryCopyFormat);
extern bool GeneratingSubplans(void);
extern bool ContainsLocalTableDistributedTableJoin(List* rangeTableList);
extern void ReplaceRTERelationWithRteSubquery(RangeTblEntry* rangeTableEntry,
                                              List* requiredAttrNumbers,
                                              RecursivePlanningContext* context,
                                              RTEPermissionInfo* perminfo);
extern bool IsRecursivelyPlannableRelation(RangeTblEntry* rangeTableEntry);
extern bool IsRelationLocalTableOrMatView(Oid relationId);
extern bool ContainsReferencesToOuterQuery(Query* query);
extern void UpdateVarNosInNode(Node* node, Index newVarNo);

#endif /* RECURSIVE_PLANNING_H */
