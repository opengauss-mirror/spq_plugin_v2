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
 * log_utils.h
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef LOG_UTILS_H
#define LOG_UTILS_H

#include "utils/guc.h"

/* do not log */
#define CITUS_LOG_LEVEL_OFF 0
extern bool IsLoggableLevel(int logLevel);

#undef ereport

#define ereport(elevel, rest)                     \
    do {                                          \
        int ereport_loglevel = elevel;            \
        (void)(ereport_loglevel);                 \
        ereport_domain(elevel, TEXTDOMAIN, rest); \
    } while (0)

#endif /* LOG_UTILS_H */
