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
 * worker_transaction.h
 *	  Type and function declarations used in performing transactions across
 *	  workers.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef WORKER_TRANSACTION_H
#define WORKER_TRANSACTION_H

#include "storage/lock/lock.h"

#include "distributed/connection_management.h"
#include "distributed/worker_manager.h"

/*
 * TargetWorkerSet is used for determining the type of workers that a command
 * is targeted to.
 */
typedef enum TargetWorkerSet {
    /*
     * All the active primary nodes in the metadata which have metadata
     * except the coordinator
     */
    NON_COORDINATOR_METADATA_NODES,

    /*
     * All the active primary nodes in the metadata except the coordinator
     */
    NON_COORDINATOR_NODES,

    /*
     * All active primary nodes in the metadata
     */
    ALL_SHARD_NODES,

    /*
     * All the active primary nodes in the metadata which have metadata
     * (includes the coodinator if it is added)
     */
    METADATA_NODES
} TargetWorkerSet;

/* Functions declarations for worker transactions */
extern List* GetWorkerTransactions(void);
extern List* TargetWorkerSetNodeList(TargetWorkerSet targetWorkerSet, LOCKMODE lockMode);
extern void SendCommandToWorker(const char* nodeName, int32 nodePort,
                                const char* command);
extern void SendCommandToWorkersAsUser(TargetWorkerSet targetWorkerSet,
                                       const char* nodeUser, const char* command);
extern void SendCommandToWorkerAsUser(const char* nodeName, int32 nodePort,
                                      const char* nodeUser, const char* command);
extern bool SendOptionalCommandListToWorkerOutsideTransaction(const char* nodeName,
                                                              int32 nodePort,
                                                              const char* nodeUser,
                                                              List* commandList);
extern bool SendOptionalCommandListToWorkerOutsideTransactionWithConnection(
    MultiConnection* workerConnection, List* commandList);
extern bool SendOptionalMetadataCommandListToWorkerInCoordinatedTransaction(
    const char* nodeName, int32 nodePort, const char* nodeUser, List* commandList);
extern void SendCommandToWorkersWithMetadata(const char* command);
extern void SendCommandToWorkersWithMetadataViaSuperUser(const char* command);
extern void SendCommandListToWorkersWithMetadata(List* commands);
extern void SendBareCommandListToMetadataWorkers(List* commandList);
extern void EnsureNoModificationsHaveBeenDone(void);
extern void SendCommandListToWorkerOutsideTransaction(const char* nodeName,
                                                      int32 nodePort,
                                                      const char* nodeUser,
                                                      List* commandList);
extern void SendCommandListToWorkerOutsideTransactionWithConnection(
    MultiConnection* workerConnection, List* commandList);
extern void SendCommandListToWorkerListWithBareConnections(List* workerConnections,
                                                           List* commandList);
extern void SendMetadataCommandListToWorkerListInCoordinatedTransaction(
    List* workerNodeList, const char* nodeUser, List* commandList);
extern void RemoveWorkerTransaction(const char* nodeName, int32 nodePort);

/* helper functions for worker transactions */
extern bool IsWorkerTransactionActive(void);

extern bool IsWorkerTheCurrentNode(WorkerNode* workerNode);

#endif /* WORKER_TRANSACTION_H */
