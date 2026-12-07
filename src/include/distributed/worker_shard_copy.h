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
 * worker_shard_copy.c
 *	 Copy data to destination shard in a push approach.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *
 *-------------------------------------------------------------------------
 */

#ifndef WORKER_SHARD_COPY_H_
#define WORKER_SHARD_COPY_H_

extern DestReceiver* CreateShardCopyDestReceiver(EState* executorState,
                                                 List* destinationShardFullyQualifiedName,
                                                 uint32_t destinationNodeId);

extern DestReceiver* CreateShardCopyDestReceiver(EState* executorState,
                                                 List* destinationShardFullyQualifiedName,
                                                 char* destinationNodeName,
                                                 int32 destinationNodePort,
                                                 bool localCopy);

extern const char* CopyableColumnNamesFromRelationName(const char* schemaName,
                                                       const char* relationName);

extern const char* CopyableColumnNamesFromTupleDesc(TupleDesc tupdesc);

#endif /* WORKER_SHARD_COPY_H_ */
