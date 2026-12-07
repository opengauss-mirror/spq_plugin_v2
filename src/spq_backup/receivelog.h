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

#ifndef SRC_BIN_PG_BASEBACKUP_RECEIVELOG_H
#define SRC_BIN_PG_BASEBACKUP_RECEIVELOG_H
#include "access/xlogdefs.h"

namespace Spq {

/*
 * Called before trying to read more data or when a segment is
 * finished. Return true to stop streaming.
 */
typedef bool (*stream_stop_callback)(XLogRecPtr segendpos, uint32 timeline,
                                     bool segment_finished, XLogRecPtr endPos);

bool ReceiveXlogStream(PGconn* conn, XLogRecPtr startpos, uint32 timeline,
                       const char* sysidentifier, const char* basedir,
                       stream_stop_callback stream_stop, XLogRecPtr* endPos,
                       int standby_message_timeout_local, bool rename_partial);

}  // namespace Spq

#endif  // SRC_BIN_PG_BASEBACKUP_RECEIVELOG_H