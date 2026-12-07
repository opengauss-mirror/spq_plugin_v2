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
 * intermediate_result_pruning.h
 *   Functions for pruning intermediate result broadcasting.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef INTERMEDIATE_RESULT_PRUNING_H
#define INTERMEDIATE_RESULT_PRUNING_H

#include "distributed/subplan_execution.h"

extern List* FindSubPlanUsages(DistributedPlan* plan);
extern List* FindAllWorkerNodesUsingSubplan(HTAB* intermediateResultsHash,
                                            char* resultId);
extern HTAB* MakeIntermediateResultHTAB(void);
extern void RecordSubplanExecutionsOnNodes(HTAB* intermediateResultsHash,
                                           DistributedPlan* distributedPlan);
extern IntermediateResultsHashEntry* SearchIntermediateResult(HTAB* resultsHash,
                                                              char* resultId);

#endif /* INTERMEDIATE_RESULT_PRUNING_H */
