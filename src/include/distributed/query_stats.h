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
 * stats_statements.h
 *    Statement-level statistics for distributed queries.
 *
 * Copyright (c) Citus Data, Inc.
 *-------------------------------------------------------------------------
 */

#ifndef QUERY_STATS_H
#define QUERY_STATS_H

#include "distributed/multi_server_executor.h"

#define STATS_SHARED_MEM_NAME "spq_query_stats"

extern Size SpqQueryStatsSharedMemSize(void);
extern void InitializeSpqQueryStats(void);
extern void SpqQueryStatsExecutorsEntry(uint64 uniqueSQLId,
                                        MultiExecutorType executorType,
                                        char* partitionKey);
extern void SpqQueryStatsSynchronizeEntries(void);
extern int StatStatementsMax;

typedef enum {
    STAT_STATEMENTS_TRACK_NONE = 0,
    STAT_STATEMENTS_TRACK_ALL = 1
} StatStatementsTrackType;

#endif /* QUERY_STATS_H */
