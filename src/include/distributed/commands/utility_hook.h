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
 * utility_hook.h
 *	  Citus utility hook and related functionality.
 *
 * Copyright (c) Citus Data, Inc.
 *-------------------------------------------------------------------------
 */

#ifndef MULTI_UTILITY_H
#define MULTI_UTILITY_H

#include "postgres.h"

#include "tcop/utility.h"
#include "utils/relcache.h"

#include "pg_version_constants.h"

#include "distributed/coordinator_protocol.h"
#include "distributed/function_call_delegation.h"
#include "distributed/version_compat.h"
#include "distributed/worker_transaction.h"

typedef enum {
    CREATE_OBJECT_PROPAGATION_DEFERRED = 0,
    CREATE_OBJECT_PROPAGATION_AUTOMATIC = 1,
    CREATE_OBJECT_PROPAGATION_IMMEDIATE = 2
} CreateObjectPropagationOptions;

typedef enum {
    PROPSETCMD_INVALID = -1,
    PROPSETCMD_NONE,    /* do not propagate SET commands */
    PROPSETCMD_LOCAL,   /* propagate SET LOCAL commands */
    PROPSETCMD_SESSION, /* propagate SET commands, but not SET LOCAL ones */
    PROPSETCMD_ALL      /* propagate all SET commands */
} PropSetCmdBehavior;

extern bool EnableCreateTypePropagation;
extern bool EnableAlterDatabaseOwner;
extern int UtilityHookLevel;

/*
 * A DDLJob encapsulates the remote tasks and commands needed to process all or
 * part of a distributed DDL command. It hold the target object's address,
 * the original DDL command string (for MX DDL propagation), and a task list of
 * DDL_TASK-type Tasks to be executed.
 */
typedef struct DDLJob {
    ObjectAddress targetObjectAddress; /* target distributed object address */

    /*
     * Whether to commit and start a new transaction before sending commands
     * (only applies to CONCURRENTLY commands). This is needed for REINDEX CONCURRENTLY
     * and CREATE INDEX CONCURRENTLY on local shards, which would otherwise
     * get blocked waiting for the current transaction to finish.
     */
    bool startNewTransaction;

    /*
     * Command to run in MX nodes when metadata is synced
     * This is usually the initial (coordinator) DDL command string
     */
    const char* metadataSyncCommand;

    List* taskList; /* worker DDL tasks to execute */
} DDLJob;

extern THR_LOCAL ProcessUtility_hook_type PrevProcessUtility;

extern void multi_ProcessUtility(processutility_context* processutility_cxt,
                                 DestReceiver* dest,
#ifdef PGXC
                                 bool sentToRemote,
#endif /* PGXC */
                                 char* completionTag, ProcessUtilityContext context,
                                 bool isCTAS);

/*
 * ProcessUtilityParseTree is a convenience method to create a PlannedStmt out of
 * pieces of a utility statement before invoking ProcessUtility.
 */
void ProcessUtilityParseTree(Node* node, const char* queryString,
                             ProcessUtilityContext context, ParamListInfo params,
                             DestReceiver* dest);

extern void MarkInvalidateForeignKeyGraph(void);
extern void InvalidateForeignKeyGraphForDDL(void);
extern List* DDLTaskList(Oid relationId, const char* commandString);
extern List* NodeDDLTaskList(TargetWorkerSet targets, List* commands);
extern bool AlterTableInProgress(void);
extern bool DropSchemaOrDBInProgress(void);
extern void UndistributeDisconnectedCitusLocalTables(void);
extern void NotifyUtilityHookConstraintDropped(void);
extern void ResetConstraintDropped(void);
extern void ExecuteDistributedDDLJob(DDLJob* ddlJob);
#endif /* MULTI_UTILITY_H */
