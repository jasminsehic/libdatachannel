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
#include <functional>
#include <future>
#include <memory>
#include <string>

namespace rtc::impl {

class Certificate;

struct ThreadPoolStats {
	int workerCount;
	int busyWorkerCount;
	std::size_t queuedTaskCount;
};

RTC_CPP_EXPORT ThreadPoolStats getThreadPoolStats();
RTC_CPP_EXPORT std::future<void> enqueueThreadPoolTaskForTesting(std::function<void()> task);
RTC_CPP_EXPORT std::shared_future<std::shared_ptr<Certificate>> makeCertificateForTesting();
RTC_CPP_EXPORT bool runSctpLowerTransportStarvationTest(std::string &failure);

} // namespace rtc::impl

#endif

#endif
