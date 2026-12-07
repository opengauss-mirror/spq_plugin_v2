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
 * citus_acquire_lock.h
 *	  Background worker to help with acquiering locks by canceling competing backends.
 *
 * Copyright (c) Citus Data, Inc.
 *
 *-------------------------------------------------------------------------
 */

#ifndef CITUS_ACQUIRE_LOCK_H
#define CITUS_ACQUIRE_LOCK_H

#include "postmaster/bgworker.h"
#ifdef DISABLE_OG_COMMENTS
BackgroundWorkerHandle* StartLockAcquireHelperBackgroundWorker(int backendToHelp,
                                                               int32 lock_cooldown);
#endif
#endif /* CITUS_ACQUIRE_LOCK_H */
