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
 * repartition_executor.h
 *
 * Declarations for public functions and types related to repartition of
 * select query results.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef REPARTITION_EXECUTOR_H
#define REPARTITION_EXECUTOR_H

extern int DistributionColumnIndex(List* insertTargetList, Var* distributionColumn);
extern List* GenerateTaskListWithColocatedIntermediateResults(
    Oid targetRelationId, Query* modifyQueryViaCoordinatorOrRepartition,
    char* resultIdPrefix);
extern List* GenerateTaskListWithRedistributedResults(
    Query* modifyQueryViaCoordinatorOrRepartition, CitusTableCacheEntry* targetRelation,
    List** redistributedResults, bool useBinaryFormat);
extern bool IsSupportedRedistributionTarget(Oid targetRelationId);
extern bool IsRedistributablePlan(Plan* selectPlan);

#endif /* REPARTITION_EXECUTOR_H */
