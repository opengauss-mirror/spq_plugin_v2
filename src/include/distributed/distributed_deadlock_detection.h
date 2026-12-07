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
 * distributed_deadlock_detection.h
 *	  Type and function declarations used for performing distributed deadlock
 *	  detection.
 *
 * Copyright (c) Citus Data, Inc.
 *-------------------------------------------------------------------------
 */

#ifndef DISTRIBUTED_DEADLOCK_DETECTION_H
#define DISTRIBUTED_DEADLOCK_DETECTION_H

#include "postgres.h"

#include "access/hash.h"
#include "nodes/pg_list.h"

#include "distributed/backend_data.h"
#include "distributed/listutils.h"
#include "distributed/lock_graph.h"
#include "distributed/transaction_identifier.h"

typedef struct TransactionNode {
    DistributedTransactionId transactionId;

    /* list of TransactionNode that this distributed transaction is waiting for */
    List* waitsFor;

    /* backend that is on the initiator node */
    PGPROC* initiatorProc;

    bool transactionVisited;
} TransactionNode;

extern bool CheckForDistributedDeadlocks(void);
extern HTAB* BuildAdjacencyListsForWaitGraph(WaitGraph* waitGraph);
extern char* WaitsForToString(List* waitsFor);

#endif /* DISTRIBUTED_DEADLOCK_DETECTION_H */
