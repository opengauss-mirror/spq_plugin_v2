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

#ifndef ADAPTIVE_EXECUTOR_H
#define ADAPTIVE_EXECUTOR_H

#include "distributed/multi_physical_planner.h"

extern uint64 ExecuteTaskList(RowModifyLevel modLevel, List* taskList);
extern uint64 ExecuteUtilityTaskList(List* utilityTaskList, bool localExecutionSupported);
extern uint64 ExecuteUtilityTaskListExtended(List* utilityTaskList, int poolSize,
                                             bool localExecutionSupported);
extern uint64 ExecuteTaskListOutsideTransaction(RowModifyLevel modLevel, List* taskList,
                                                int targetPoolSize, List* jobIdList);

#endif /* ADAPTIVE_EXECUTOR_H */
