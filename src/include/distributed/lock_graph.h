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
 * lock_graph.h
 *
 * Data structures and functions for gathering lock graphs between
 * distributed transactions.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef LOCK_GRAPH_H
#define LOCK_GRAPH_H

#include "postgres.h"

#include "libpq/libpq-fe.h"

#include "datatype/timestamp.h"
#include "storage/lock/lock.h"

#include "distributed/backend_data.h"

/*
 * Describes an edge in a waiting-for graph of locks.  This isn't used for
 * deadlock-checking directly, but to gather the information necessary to
 * do so.
 *
 * The datatypes here are a bit looser than strictly necessary, because
 * they're transported as the return type from an SQL function.
 */
typedef struct WaitEdge {
    uint64 waitingGPid;
    int waitingPid;
    int waitingNodeId;
    int64 waitingTransactionNum;
    TimestampTz waitingTransactionStamp;

    uint64 blockingGPid;
    int blockingPid;
    int blockingNodeId;
    int64 blockingTransactionNum;
    TimestampTz blockingTransactionStamp;

    /* blocking transaction is also waiting on a lock */
    bool isBlockingXactWaiting;
} WaitEdge;

/*
 * WaitGraph represent a graph of wait edges as an adjacency list.
 */
typedef struct WaitGraph {
    int localNodeId;
    int allocatedSize;
    int edgeCount;
    WaitEdge* edges;
} WaitGraph;

extern WaitGraph* BuildGlobalWaitGraph(bool onlyDistributedTx);
extern bool IsProcessWaitingForLock(PGPROC* proc);
extern bool IsInDistributedTransaction(BackendData* backendData);
extern TimestampTz ParseTimestampTzField(PGresult* result, int rowIndex, int colIndex);
extern int64 ParseIntField(PGresult* result, int rowIndex, int colIndex);

/* some utility function to parse results */
extern int64 ParseIntField(PGresult* result, int rowIndex, int colIndex);
extern bool ParseBoolField(PGresult* result, int rowIndex, int colIndex);
extern TimestampTz ParseTimestampTzField(PGresult* result, int rowIndex, int colIndex);

#endif /* LOCK_GRAPH_H */
