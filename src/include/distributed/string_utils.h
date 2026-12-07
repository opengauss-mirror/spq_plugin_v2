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
 * string_utils.h
 *   Utilities related to strings.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef CITUS_STRING_UTILS_H
#define CITUS_STRING_UTILS_H

#include "postgres.h"

extern char* ConvertIntToString(int val);

#define StringStartsWith(str, prefix) (strncmp(str, prefix, strlen(prefix)) == 0)

extern char* pg_clean_ascii(const char* str, int alloc_flags);

bool SplitGUCList(char* rawstring, char separator, List** namelist);

/* IP address, hostname and port validation functions */
extern bool IsValidIPAddress(const char* ip);
extern bool IsValidHostname(const char* hostname);
extern bool IsValidPort(int port);
extern bool ValidateNodeAddress(const char* address, int port);
extern void CheckIPPort(const char* ip, int port);
#endif /* CITUS_STRING_UTILS_H */