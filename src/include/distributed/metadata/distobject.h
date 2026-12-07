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
 * distobject.h
 *	  Declarations for functions to work with pg_dist_object
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef CITUS_METADATA_DISTOBJECT_H
#define CITUS_METADATA_DISTOBJECT_H

#include "postgres.h"

#include "catalog/objectaddress.h"
#include "distributed/citus_ruleutils.h"

#define INVALID_DISTRIBUTION_ARGUMENT_INDEX -1
#define NO_FORCE_PUSHDOWN 0

extern bool ObjectExists(const ObjectAddress* address);
extern bool CitusExtensionObject(const ObjectAddress* objectAddress);
extern bool IsAnyObjectDistributed(const List* addresses);
extern bool ClusterHasDistributedFunctionWithDistArgument(void);
extern void MarkObjectDistributed(const ObjectAddress* distAddress);
extern void MarkObjectDistributedViaSuperUser(const ObjectAddress* distAddress);
extern void MarkObjectDistributedLocally(const ObjectAddress* distAddress);
extern void UnmarkObjectDistributed(const ObjectAddress* address);
extern bool IsTableOwnedByExtension(Oid relationId);
extern bool ObjectAddressDependsOnExtension(const ObjectAddress* target);
extern bool IsAnyObjectAddressOwnedByExtension(const List* targets,
                                               ObjectAddress* extensionAddress);
extern ObjectAddress* FirstExtensionWithSchema(Oid schemaId);
extern bool IsObjectAddressOwnedByCitus(const ObjectAddress* objectAddress);
extern ObjectAddress PgGetObjectAddress(char* ttype, ArrayType* namearr,
                                        ArrayType* argsarr);
extern List* GetDistributedObjectAddressList(void);
extern char* GetRoleSpecObjectForUser(Oid roleOid);

extern void UpdateDistributedObjectColocationId(uint32 oldColocationId,
                                                uint32 newColocationId);
extern List* DistributedFunctionList(void);
extern List* DistributedSequenceList(void);
#endif /* CITUS_METADATA_DISTOBJECT_H */
