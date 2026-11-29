/**
 * Copyright (c) 2026
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#ifndef RTC_IMPL_THREADPOOLDIAGNOSTICS_H
#define RTC_IMPL_THREADPOOLDIAGNOSTICS_H

#ifdef RTC_ENABLE_INTERNAL_TESTS

#include "rtc/common.hpp"

#include <cstddef>

namespace rtc::impl {

struct ThreadPoolStats {
	int workerCount;
	int busyWorkerCount;
	std::size_t queuedTaskCount;
};

RTC_CPP_EXPORT ThreadPoolStats getThreadPoolStats();

} // namespace rtc::impl

#endif

#endif
