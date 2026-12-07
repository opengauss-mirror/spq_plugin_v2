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
 * query_pushdown_planning.h
 *
 * Copyright (c) Citus Data, Inc.
 *    Function declarations used in query pushdown logic.
 *
 *-------------------------------------------------------------------------
 */

#ifndef QUERY_PUSHDOWN_PLANNING
#define QUERY_PUSHDOWN_PLANNING

#include "postgres.h"

#include "distributed/distributed_planner.h"
#include "distributed/errormessage.h"
#include "distributed/log_utils.h"
#include "distributed/multi_logical_planner.h"
#include "distributed/multi_physical_planner.h"

extern bool CanPushdownSubquery(Query* subqueryTree, bool outerMostQueryHasLimit);
extern bool ShouldUseSubqueryPushDown(
    Query* originalQuery, Query* rewrittenQuery,
    PlannerRestrictionContext* plannerRestrictionContext);
extern bool JoinTreeContainsSubquery(Query* query);
extern bool IsNodeSubquery(Node* node);
extern bool HasEmptyJoinTree(Query* query);
extern bool WhereOrHavingClauseContainsSubquery(Query* query);
extern bool TargetListContainsSubquery(List* targetList);
extern bool SafeToPushdownWindowFunction(Query* query, StringInfo* errorDetail);
extern MultiNode* SubqueryMultiNodeTree(
    Query* originalQuery, Query* queryTree,
    PlannerRestrictionContext* plannerRestrictionContext);
extern DeferredErrorMessage* DeferErrorIfUnsupportedSubqueryPushdown(
    Query* originalQuery, PlannerRestrictionContext* plannerRestrictionContext);
extern DeferredErrorMessage* DeferErrorIfCannotPushdownSubquery(
    Query* subqueryTree, bool outerMostQueryHasLimit);
extern DeferredErrorMessage* DeferErrorIfUnsupportedUnionQuery(Query* queryTree);
extern bool IsJsonTableRTE(RangeTblEntry* rte);

#endif /* QUERY_PUSHDOWN_PLANNING_H */
