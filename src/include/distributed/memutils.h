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

/*
 * memutils.h
 *   utility functions to help with postgres' memory management primitives
 */

#ifndef SPQ_MEMUTILS_H
#define SPQ_MEMUTILS_H

#include "utils/palloc.h"

namespace spq {
/** The memory address alignment size is defined as 8 bytes, because some arm platform
 instructions require at least 4 bytes alignment.*/
constexpr int SHARE_MEM_ALIGN_SIZE = 8;

}  // namespace spq

#endif /*SPQ_MEMUTILS_H */
