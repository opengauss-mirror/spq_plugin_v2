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
 * version_compat.h
 *	  Compatibility macros for writing code agnostic to PostgreSQL versions
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef VERSION_COMPAT_H
#define VERSION_COMPAT_H

#include "postgres.h"
#include "spq_config.h"

#include "access/heapam.h"
#include "access/sdir.h"
#include "catalog/namespace.h"
#include "commands/explain.h"
#include "commands/sequence.h"
#include "executor/tuptable.h"
#include "nodes/parsenodes.h"
#include "optimizer/planner.h"
#include "parser/parse_func.h"
#include "tcop/tcopprot.h"

#include "pg_version_compat.h"

#include "distributed/citus_ruleutils.h"
#include "distributed/citus_safe_lib.h"

typedef struct {
    File fd;
    off_t offset;
} FileCompat;

static inline int128 NextvalInternalCompat(Oid sequenceId)
{
#if OPENGAUSS_VERSION_NUM < 70000
    return nextval_internal(sequenceId);
#else
    return nextval_internal(sequenceId, true, false);
#endif
}

static inline int FileWriteCompat(FileCompat* file, char* buffer, int amount,
                                  uint32 wait_event_info)
{
    int count = FilePWrite(file->fd, buffer, amount, file->offset, wait_event_info);
    if (count > 0) {
        file->offset += count;
    }
    return count;
}

static inline int FileReadCompat(FileCompat* file, char* buffer, int amount,
                                 uint32 wait_event_info)
{
    int count = FilePRead(file->fd, buffer, amount, file->offset, wait_event_info);
    if (count > 0) {
        file->offset += count;
    }
    return count;
}

static inline FileCompat FileCompatFromFileStart(File fileDesc)
{
    FileCompat fc;

    /* ensure uninitialized padding doesn't escape the function */
    memset_struct_0(fc);
    fc.fd = fileDesc;
    fc.offset = 0;

    return fc;
}

#endif /* VERSION_COMPAT_H */
