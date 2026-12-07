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
 * safe_lib.h
 *
 * This file contains helper functions to expand on the _s functions from
 * safestringlib.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef CITUS_safe_lib_H
#define CITUS_safe_lib_H

#include "postgres.h"

#include "safe_lib.h"

/* GCC supports format attributes */
#if defined(__GNUC__)
#define pg_attribute_format_arg(a) __attribute__((format_arg(a)))
#define pg_attribute_printf(f, a) __attribute__((format(PG_PRINTF_ATTRIBUTE, f, a)))
#else
#define pg_attribute_format_arg(a)
#define pg_attribute_printf(f, a)
#endif

extern void ereport_constraint_handler(const char* message, void* pointer, errno_t error);
extern int64 SafeStringToInt64(const char* str);
extern int32 SafeStringToInt32(const char* str);
extern uint64 SafeStringToUint64(const char* str);
extern void SafeQsort(void* ptr, rsize_t count, rsize_t size,
                      int (*comp)(const void*, const void*));
void* SafeBsearch(const void* key, const void* ptr, rsize_t count, rsize_t size,
                  int (*comp)(const void*, const void*));
int SafeSnprintf(char* str, rsize_t count, const char* fmt, ...)
    pg_attribute_printf(3, 4);

#define memset_struct_0(variable) memset(&variable, 0, sizeof(variable))

#endif
