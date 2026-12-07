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
 * multi_explain.h
 *	  Explain support for Citus.
 *
 * Copyright (c) Citus Data, Inc.
 *-------------------------------------------------------------------------
 */

#ifndef MULTI_EXPLAIN_H
#define MULTI_EXPLAIN_H

#include "tuple_destination.h"

#include "executor/executor.h"

typedef enum {
    EXPLAIN_ANALYZE_SORT_BY_TIME = 0,
    EXPLAIN_ANALYZE_SORT_BY_TASK_ID = 1
} ExplainAnalyzeSortMethods;

// @FIXME: copied from pg 17, we don't need it.
/*
 * Private state of a query environment.
 */
struct QueryEnvironment {
    List* namedRelList;
};

extern void FreeSavedExplainPlan(void);
extern List* ExplainAnalyzeTaskList(List* originalTaskList,
                                    TupleDestination* defaultTupleDest,
                                    TupleDesc tupleDesc, ParamListInfo params);
extern bool RequestedForExplainAnalyze(CitusScanState* node);
extern void ResetExplainAnalyzeData(List* taskList);

#endif /* MULTI_EXPLAIN_H */
