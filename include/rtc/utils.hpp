/**
 * Copyright (c) 2019-2021 Paul-Louis Ageneau
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#ifndef RTC_UTILS_H
#define RTC_UTILS_H

#include <algorithm>
#include <cctype>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <tuple>
#include <utility>

#ifdef RTC_ENABLE_INTERNAL_TESTS
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <thread>
#include <typeinfo>
#endif

namespace rtc {

// overloaded helper
template <class... Ts> struct overloaded : Ts... { using Ts::operator()...; };
template <class... Ts> overloaded(Ts...) -> overloaded<Ts...>;

// weak_ptr bind helper
template <typename F, typename T, typename... Args> auto weak_bind(F &&f, T *t, Args &&..._args) {
	return [bound = std::bind(f, t, _args...), weak_this = t->weak_from_this()](auto &&...args) {
		if (auto shared_this = weak_this.lock())
			return bound(args...);
		else
			return static_cast<decltype(bound(args...))>(false);
	};
}

// scope_guard helper
class scope_guard final {
public:
	scope_guard(std::function<void()> func) : function(std::move(func)) {}
	scope_guard(scope_guard &&other) = delete;
	scope_guard(const scope_guard &) = delete;
	void operator=(const scope_guard &) = delete;

	~scope_guard() {
		if (function)
			function();
	}

private:
	std::function<void()> function;
};

// callback with built-in synchronization
template <typename... Args> class synchronized_callback {
public:
	synchronized_callback() = default;
	synchronized_callback(synchronized_callback &&cb) { *this = std::move(cb); }
	synchronized_callback(const synchronized_callback &cb) { *this = cb; }
	synchronized_callback(std::function<void(Args...)> func) { *this = std::move(func); }
	virtual ~synchronized_callback() { *this = nullptr; }

	synchronized_callback &operator=(synchronized_callback &&cb) {
		std::scoped_lock lock(mutex, cb.mutex);
		set(std::exchange(cb.callback, nullptr));
		return *this;
	}

	synchronized_callback &operator=(const synchronized_callback &cb) {
		std::scoped_lock lock(mutex, cb.mutex);
		set(cb.callback);
		return *this;
	}

	synchronized_callback &operator=(std::function<void(Args...)> func) {
#ifdef RTC_ENABLE_INTERNAL_TESTS
		const auto waitStart = std::chrono::steady_clock::now();
		std::unique_lock<std::recursive_mutex> lock(mutex, std::defer_lock);
		if (!lock.try_lock()) {
			const auto owner = mCallbackOwner.load();
			const auto started = mCallbackStartedNs.load();
			const auto held = started ? nowNs() - started : 0;
			std::clog << "Callback mutex contended, operation=set, type="
			          << typeid(synchronized_callback<Args...>).name()
			          << ", thread=" << std::this_thread::get_id()
			          << ", owner=" << owner << ", owner_held_us=" << held / 1000
			          << std::endl;
			lock.lock();
		}
		const auto wait = std::chrono::duration_cast<std::chrono::microseconds>(
		    std::chrono::steady_clock::now() - waitStart).count();
		if (wait >= 1000)
			std::clog << "Callback mutex wait=" << wait << "us, operation=set, type="
			          << typeid(synchronized_callback<Args...>).name()
			          << ", thread=" << std::this_thread::get_id() << std::endl;
		const auto holdStart = std::chrono::steady_clock::now();
		set(std::move(func));
		const auto held = std::chrono::duration_cast<std::chrono::microseconds>(
		    std::chrono::steady_clock::now() - holdStart).count();
		if (held >= 1000)
			std::clog << "Callback mutex held=" << held << "us, operation=set, type="
			          << typeid(synchronized_callback<Args...>).name()
			          << ", thread=" << std::this_thread::get_id() << std::endl;
#else
		std::lock_guard lock(mutex);
		set(std::move(func));
#endif
		return *this;
	}

	bool operator()(Args... args) const {
#ifdef RTC_ENABLE_INTERNAL_TESTS
		const auto waitStart = std::chrono::steady_clock::now();
		std::unique_lock<std::recursive_mutex> lock(mutex, std::defer_lock);
		if (!lock.try_lock()) {
			const auto owner = mCallbackOwner.load();
			const auto started = mCallbackStartedNs.load();
			const auto held = started ? nowNs() - started : 0;
			std::clog << "Callback mutex contended, operation=invoke, type="
			          << typeid(synchronized_callback<Args...>).name()
			          << ", thread=" << std::this_thread::get_id()
			          << ", owner=" << owner << ", owner_held_us=" << held / 1000
			          << std::endl;
			lock.lock();
		}
		const auto wait = std::chrono::duration_cast<std::chrono::microseconds>(
		    std::chrono::steady_clock::now() - waitStart).count();
		if (wait >= 1000)
			std::clog << "Callback mutex wait=" << wait << "us, operation=invoke, type="
			          << typeid(synchronized_callback<Args...>).name()
			          << ", thread=" << std::this_thread::get_id() << std::endl;
		if (mCallbackDepth.fetch_add(1) == 0) {
			mCallbackOwner.store(std::hash<std::thread::id>{}(std::this_thread::get_id()));
			mCallbackStartedNs.store(nowNs());
		}
		const auto holdStart = std::chrono::steady_clock::now();
		auto cleanup = scope_guard([&] {
			const auto held = std::chrono::duration_cast<std::chrono::microseconds>(
			    std::chrono::steady_clock::now() - holdStart).count();
			if (held >= 1000)
				std::clog << "Callback mutex held=" << held << "us, operation=invoke, type="
				          << typeid(synchronized_callback<Args...>).name()
				          << ", thread=" << std::this_thread::get_id() << std::endl;
			if (mCallbackDepth.fetch_sub(1) == 1) {
				mCallbackOwner.store(0);
				mCallbackStartedNs.store(0);
			}
		});
		return call(std::move(args)...);
#else
		std::lock_guard lock(mutex);
		return call(std::move(args)...);
#endif
	}

	operator bool() const {
		std::lock_guard lock(mutex);
		return callback ? true : false;
	}

protected:
	virtual void set(std::function<void(Args...)> func) { callback = std::move(func); }
	virtual bool call(Args... args) const {
		if (!callback)
			return false;

		callback(std::move(args)...);
		return true;
	}

	std::function<void(Args...)> callback;
	mutable std::recursive_mutex mutex;
#ifdef RTC_ENABLE_INTERNAL_TESTS
private:
	static std::int64_t nowNs() {
		return std::chrono::duration_cast<std::chrono::nanoseconds>(
		           std::chrono::steady_clock::now().time_since_epoch()).count();
	}
	mutable std::atomic<unsigned int> mCallbackDepth{0};
	mutable std::atomic<std::uint64_t> mCallbackOwner{0};
	mutable std::atomic<std::int64_t> mCallbackStartedNs{0};
#endif
};

// callback with built-in synchronization and replay of the last missed call
template <typename... Args>
class synchronized_stored_callback final : public synchronized_callback<Args...> {
public:
	template <typename... CArgs>
	synchronized_stored_callback(CArgs &&...cargs)
	    : synchronized_callback<Args...>(std::forward<CArgs>(cargs)...) {}
	~synchronized_stored_callback() {}

private:
	void set(std::function<void(Args...)> func) {
		synchronized_callback<Args...>::set(func);
		if (func && stored) {
			std::apply(func, std::move(*stored));
			stored.reset();
		}
	}

	bool call(Args... args) const {
		if (!synchronized_callback<Args...>::call(args...))
			stored.emplace(std::move(args)...);

		return true;
	}

	mutable std::optional<std::tuple<Args...>> stored;
};

// pimpl base class
template <typename T> using impl_ptr = std::shared_ptr<T>;
template <typename T> class CheshireCat {
public:
	CheshireCat(impl_ptr<T> impl) : mImpl(std::move(impl)) {}
	template <typename... Args>
	CheshireCat(Args... args) : mImpl(std::make_shared<T>(std::forward<Args>(args)...)) {}
	CheshireCat(CheshireCat<T> &&cc) { *this = std::move(cc); }
	CheshireCat(const CheshireCat<T> &) = delete;

	virtual ~CheshireCat() = default;

	CheshireCat &operator=(CheshireCat<T> &&cc) {
		mImpl = std::move(cc.mImpl);
		return *this;
	};
	CheshireCat &operator=(const CheshireCat<T> &) = delete;

protected:
	impl_ptr<T> impl() { return mImpl; }
	impl_ptr<const T> impl() const { return mImpl; }

private:
	impl_ptr<T> mImpl;
};

// case-insensitive string comparator using std::tolower
class case_insensitive_less : public std::less<std::string> {
public:
	bool operator()(const std::string &lhs, const std::string &rhs) const {
		return std::lexicographical_compare(lhs.begin(), lhs.end(), rhs.begin(), rhs.end(),
		                                    [](auto a, auto b) {
			                                    return std::tolower(static_cast<unsigned char>(a)) <
			                                           std::tolower(static_cast<unsigned char>(b));
		                                    });
	}
};

} // namespace rtc

#endif
