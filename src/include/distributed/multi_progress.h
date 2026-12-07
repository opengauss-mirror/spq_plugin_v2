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
 * multi_progress.h
 *    Declarations for public functions and variables used in progress
 *    tracking functions in Citus.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef MULTI_PROGRESS_H
#define MULTI_PROGRESS_H

#include "postgres.h"

#include "fmgr.h"

#include "nodes/pg_list.h"

// @FIXME: do opengauss need this ?
using dsm_handle = uint32;
typedef struct ProgressMonitorData {
    uint64 processId;
    int stepCount;
} ProgressMonitorData;

extern ProgressMonitorData* CreateProgressMonitor(int stepCount, Size stepSize,
                                                  dsm_handle* dsmHandle);
extern void RegisterProgressMonitor(uint64 progressTypeMagicNumber, Oid relationId,
                                    dsm_handle dsmHandle);
extern ProgressMonitorData* GetCurrentProgressMonitor(void);
extern void FinalizeCurrentProgressMonitor(void);
extern bool HasProgressMonitor(void);
extern List* ProgressMonitorList(uint64 commandTypeMagicNumber,
                                 List** attachedDSMSegmentList);
extern void DetachFromDSMSegments(List* dsmSegmentList);
extern void* ProgressMonitorSteps(ProgressMonitorData* monitor);

#endif /* MULTI_PROGRESS_H */
