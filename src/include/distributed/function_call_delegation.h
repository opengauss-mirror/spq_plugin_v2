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

/*
 * function_call_delegation.h
 *    Declarations for public functions and variables used to delegate
 *    function calls to worker nodes.
 *
 * Copyright (c), Citus Data, Inc.
 */

#ifndef FUNCTION_CALL_DELEGATION_H
#define FUNCTION_CALL_DELEGATION_H

#include "postgres.h"

#include "distributed/distributed_planner.h"
#include "distributed/multi_physical_planner.h"

PlannedStmt* TryToDelegateFunctionCall(DistributedPlanningContext* planContext);
extern void CheckAndResetAllowedShardKeyValueIfNeeded(void);
extern bool IsShardKeyValueAllowed(Const* shardKey, uint32 colocationId);

#endif /* FUNCTION_CALL_DELEGATION_H */
