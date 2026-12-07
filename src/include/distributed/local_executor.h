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
 * local_executor.h
 *	Functions and global variables to control local query execution.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef LOCAL_EXECUTION_H
#define LOCAL_EXECUTION_H

#include "distributed/citus_custom_scan.h"
#include "distributed/tuple_destination.h"

typedef enum LocalExecutionStatus {
    LOCAL_EXECUTION_REQUIRED,
    LOCAL_EXECUTION_OPTIONAL,
    LOCAL_EXECUTION_DISABLED
} LocalExecutionStatus;

/* extern function declarations */
extern LocalExecutionStatus GetCurrentLocalExecutionStatus(void);
extern uint64 ExecuteLocalTaskList(List* taskList, TupleDestination* defaultTupleDest);
extern uint64 ExecuteLocalUtilityTaskList(List* utilityTaskList);
extern uint64 ExecuteLocalTaskListExtended(List* taskList,
                                           ParamListInfo orig_paramListInfo,
                                           DistributedPlan* distributedPlan,
                                           TupleDestination* defaultTupleDest,
                                           bool isUtilityCommand);
extern void ExtractLocalAndRemoteTasks(bool readOnlyPlan, List* taskList,
                                       List** localTaskList, List** remoteTaskList);
extern void ExecuteUtilityCommand(const char* utilityCommand);
extern bool ShouldExecuteTasksLocally(List* taskList);
extern bool AnyTaskAccessesLocalNode(List* taskList);
extern bool TaskAccessesLocalNode(Task* task);
extern void EnsureCompatibleLocalExecutionState(List* taskList);
extern void ErrorIfTransactionAccessedPlacementsLocally(void);
extern void DisableLocalExecution(void);
extern void SetLocalExecutionStatus(LocalExecutionStatus newStatus);
extern void ExtractParametersForLocalExecution(ParamListInfo paramListInfo,
                                               Oid** parameterTypes,
                                               const char*** parameterValues);

#endif /* LOCAL_EXECUTION_H */
