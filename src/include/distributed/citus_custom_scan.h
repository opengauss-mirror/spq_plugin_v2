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
 * citus_custom_scan.h
 *	  Export all custom scan and custom exec methods.
 *
 * Copyright (c) Citus Data, Inc.
 *-------------------------------------------------------------------------
 */

#ifndef CITUS_CUSTOM_SCAN_H
#define CITUS_CUSTOM_SCAN_H

#include "executor/exec/execdesc.h"
#include "nodes/plannodes.h"

#include "distributed/distributed_planner.h"
#include "distributed/multi_server_executor.h"

typedef struct CitusScanState {
    ExtensiblePlanState customScanState; /* underlying custom scan node */

    /* function that gets called before postgres starts its execution */
    bool finishedPreScan; /* flag to check if the pre scan is finished */
    void (*PreExecScan)(struct CitusScanState* scanState);

    DistributedPlan* distributedPlan; /* distributed execution plan */
    MultiExecutorType executorType;   /* distributed executor type */
    bool finishedRemoteScan;          /* flag to check if remote scan is finished */
    Tuplestorestate* tuplestorestate; /* tuple store to store distributed results */
} CitusScanState;

/* custom scan methods for all executors */
extern ExtensiblePlanMethods AdaptiveExecutorCustomScanMethods;
extern ExtensiblePlanMethods NonPushableInsertSelectCustomScanMethods;
extern ExtensiblePlanMethods DelayedErrorCustomScanMethods;
extern ExtensiblePlanMethods NonPushableMergeCommandCustomScanMethods;

extern void RegisterCitusCustomScanMethods(void);
extern void CitusExplainScan(ExtensiblePlanState* node, List* ancestors,
                             struct ExplainState* es);
extern TupleDesc ScanStateGetTupleDescriptor(CitusScanState* scanState);
extern EState* ScanStateGetExecutorState(CitusScanState* scanState);

extern ExtensiblePlan* FetchCitusCustomScanIfExists(Plan* plan);
extern bool IsCitusPlan(Plan* plan);
extern bool IsCitusCustomScan(Plan* plan);

extern void SetJobColocationId(Job* job);

#endif /* CITUS_CUSTOM_SCAN_H */
