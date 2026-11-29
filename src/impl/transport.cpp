/**
 * Copyright (c) 2019-2022 Paul-Louis Ageneau
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#include "transport.hpp"

namespace rtc::impl {

Transport::Transport(shared_ptr<Transport> lower, state_callback callback)
    : mLower(std::move(lower)), mStateChangeCallback(std::move(callback)) {}

Transport::~Transport() {
	unregisterIncoming();

	if (mLower) {
		mLower->stop();
		mLower.reset();
	}
}

void Transport::registerIncoming() {
	if (mLower) {
		PLOG_VERBOSE << "Registering incoming callback";
		mLower->onRecv(std::bind(&Transport::incoming, this, std::placeholders::_1));
	}
}

void Transport::unregisterIncoming() {
	if (mLower) {
		PLOG_VERBOSE << "Unregistering incoming callback";
		mLower->onRecv(nullptr);
	}
}

Transport::State Transport::state() const { return mState; }

void Transport::onRecv(message_callback callback) {
	std::vector<message_ptr> pending;
	{
		std::lock_guard lock(mPendingMutex);
		mRecvCallback = std::move(callback);
		if (mRecvCallback)
			pending = std::move(mPendingRecv);
		else
			mPendingRecv.clear();
	}
	for (auto &msg : pending) {
		try {
			mRecvCallback(std::move(msg));
		} catch (const std::exception &e) {
			PLOG_WARNING << e.what();
		}
	}
}

void Transport::onStateChange(state_callback callback) {
	mStateChangeCallback = std::move(callback);
}

void Transport::start() { registerIncoming(); }

void Transport::stop() { unregisterIncoming(); }

bool Transport::send(message_ptr message) { return outgoing(std::move(message)); }

void Transport::recv(message_ptr message) {
	try {
		std::unique_lock lock(mPendingMutex);
		if (!mRecvCallback) {
			// No callback registered yet; buffer the message for replay when
			// onRecv() is called.  Bounded to avoid unbounded growth.
			if (mPendingRecv.size() < 8)
				mPendingRecv.push_back(std::move(message));
			else
				PLOG_WARNING << "dropping incoming message, no receive callback";
			return;
		}
		lock.unlock();
		mRecvCallback(std::move(message));
	} catch (const std::exception &e) {
		PLOG_WARNING << e.what();
	}
}

void Transport::changeState(State state) {
	try {
		if (mState.exchange(state) != state)
			mStateChangeCallback(state);
	} catch (const std::exception &e) {
		PLOG_WARNING << e.what();
	}
}

void Transport::incoming(message_ptr message) { recv(std::move(message)); }

bool Transport::outgoing(message_ptr message) {
#ifdef RTC_ENABLE_INTERNAL_TESTS
	const auto start = std::chrono::steady_clock::now();
#endif
	const bool result = mLower ? mLower->send(std::move(message)) : false;
#ifdef RTC_ENABLE_INTERNAL_TESTS
	const auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
	    std::chrono::steady_clock::now() - start).count();
	if (duration >= 1000) {
		PLOG_WARNING << "Transport lower send duration_us=" << duration
		             << ", transport=" << this << ", lower=" << mLower.get()
		             << ", thread=" << std::this_thread::get_id();
	}
#endif
	return result;
}

} // namespace rtc::impl
