/**
 * Copyright (c) 2019 Paul-Louis Ageneau
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#include "rtc/rtc.hpp"
#include "test.hpp"
#include "impl/threadpooldiagnostics.hpp"
#include "impl/sctptransport.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <iostream>
#include <memory>
#include <thread>
#include <mutex>
#include <vector>

#define CUSTOM_MAX_MESSAGE_SIZE 1048576

using namespace rtc;
using namespace std;

template <class T> weak_ptr<T> make_weak_ptr(shared_ptr<T> ptr) { return ptr; }

TestResult test_connectivity(bool);

TestResult test_connectivity() { return test_connectivity(false); }

TestResult test_connectivity_fail_on_wrong_fingerprint() { return test_connectivity(true); }


TestResult test_threadpool_certificate_starvation() {
	InitLogger(LogLevel::Warning);
	Cleanup().wait();
	SetThreadPoolSize(16);
	Preload();

	const auto workerCount = rtc::impl::getThreadPoolStats().workerCount;
	if (workerCount != 16) {
		Cleanup().wait();
		return TestResult(false, "Expected 16 thread-pool workers");
	}

	std::mutex gateMutex;
	std::condition_variable gateCondition;
	int releasedWorkers = 0;
	std::atomic<int> startedWorkers = 0;
	std::vector<std::future<void>> blockers;
	blockers.reserve(workerCount);

	for (int i = 0; i < workerCount; ++i) {
		blockers.push_back(rtc::impl::enqueueThreadPoolTaskForTesting([&, i] {
			startedWorkers.fetch_add(1);
			gateCondition.notify_all();
			std::unique_lock lock(gateMutex);
			gateCondition.wait(lock, [&] { return releasedWorkers > i; });
		}));
	}

	auto releaseWorkers = [&](int count) {
		{
			std::lock_guard lock(gateMutex);
			releasedWorkers = count;
		}
		gateCondition.notify_all();
	};

	std::shared_future<std::shared_ptr<rtc::impl::Certificate>> certificateFuture;
	std::thread certificateWaiter;
	std::promise<void> waiterStartedPromise;
	std::promise<void> waiterDonePromise;
	auto waiterStarted = waiterStartedPromise.get_future();
	auto waiterDone = waiterDonePromise.get_future();
	std::atomic<bool> certificateSucceeded = false;
	std::chrono::steady_clock::duration requesterWait{};

	auto finish = [&] {
		releaseWorkers(workerCount);
		for (auto &blocker : blockers)
			blocker.wait();
		if (certificateWaiter.joinable())
			certificateWaiter.join();
		certificateFuture = {};
		Cleanup().wait();
	};

	{
		std::unique_lock lock(gateMutex);
		if (!gateCondition.wait_for(lock, std::chrono::seconds(5), [&] {
				return startedWorkers.load() == workerCount;
			})) {
			lock.unlock();
			finish();
			return TestResult(false, "Timed out occupying all thread-pool workers");
		}
	}

	const auto saturatedStats = rtc::impl::getThreadPoolStats();
	if (saturatedStats.busyWorkerCount != workerCount || saturatedStats.queuedTaskCount != 0) {
		finish();
		return TestResult(false, "Thread pool was not exclusively occupied by blocker tasks");
	}

	const auto queuedAt = std::chrono::steady_clock::now();
	certificateFuture = rtc::impl::makeCertificateForTesting();
	const auto queuedStats = rtc::impl::getThreadPoolStats();
	if (queuedStats.busyWorkerCount != workerCount || queuedStats.queuedTaskCount != 1 ||
	    certificateFuture.wait_for(std::chrono::milliseconds(0)) != std::future_status::timeout) {
		finish();
		return TestResult(false, "Certificate task did not remain queued behind occupied workers");
	}

	certificateWaiter = std::thread([&] {
		waiterStartedPromise.set_value();
		const auto waitStartedAt = std::chrono::steady_clock::now();
		try {
			certificateFuture.get();
			certificateSucceeded = true;
		} catch (...) {
		}
		requesterWait = std::chrono::steady_clock::now() - waitStartedAt;
		waiterDonePromise.set_value();
	});

	if (waiterStarted.wait_for(std::chrono::seconds(2)) != std::future_status::ready ||
	    waiterDone.wait_for(std::chrono::milliseconds(25)) != std::future_status::timeout) {
		finish();
		return TestResult(false, "Certificate requester did not block while all workers were occupied");
	}

	releaseWorkers(1);
	const auto certificateReady =
	    certificateFuture.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	const auto requesterReady =
	    waiterDone.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
	const auto queueDelay = std::chrono::duration_cast<std::chrono::microseconds>(
	    std::chrono::steady_clock::now() - queuedAt).count();
	finish();

	if (!certificateReady || !requesterReady || !certificateSucceeded)
		return TestResult(false, "Certificate task did not complete after one worker was released");

	std::clog << "Thread-pool starvation reproduction: workers=" << workerCount
	          << ", queued_tasks=" << queuedStats.queuedTaskCount
	          << ", certificate_completion_us=" << queueDelay
	          << ", requester_wait_us="
	          << std::chrono::duration_cast<std::chrono::microseconds>(requesterWait).count()
	          << std::endl;
	return TestResult(true);
}



namespace {

class BlockingSctpLowerTransport final : public rtc::impl::Transport {
public:
	void setPeer(const std::shared_ptr<BlockingSctpLowerTransport> &peer) { mPeer = peer; }

	void block() {
		std::lock_guard lock(mMutex);
		mBlocked = true;
		mEntered = false;
	}

	bool waitUntilEntered(std::chrono::milliseconds timeout) {
		std::unique_lock lock(mMutex);
		return mCondition.wait_for(lock, timeout, [&] { return mEntered; });
	}

	void release() {
		{
			std::lock_guard lock(mMutex);
			mBlocked = false;
		}
		mCondition.notify_all();
	}

	bool send(message_ptr message) override {
		{
			std::unique_lock lock(mMutex);
			if (mBlocked) {
				mEntered = true;
				mCondition.notify_all();
				mCondition.wait(lock, [&] { return !mBlocked; });
			}
		}

		if (auto peer = mPeer.lock())
			peer->deliver(std::move(message));
		return true;
	}

	void deliver(message_ptr message) { recv(std::move(message)); }

private:
	std::weak_ptr<BlockingSctpLowerTransport> mPeer;
	std::mutex mMutex;
	std::condition_variable mCondition;
	bool mBlocked = false;
	bool mEntered = false;
};

} // namespace

TestResult test_sctp_lower_transport_starvation() {
	InitLogger(LogLevel::Warning);
	Cleanup().wait();
	SetThreadPoolSize(16);
	Preload();

	constexpr int workerCount = 16;
	struct Pair {
		std::shared_ptr<BlockingSctpLowerTransport> lowerA;
		std::shared_ptr<BlockingSctpLowerTransport> lowerB;
		std::shared_ptr<rtc::impl::SctpTransport> a;
		std::shared_ptr<rtc::impl::SctpTransport> b;
	};

	std::vector<Pair> pairs;
	std::atomic<int> connected = 0;
	std::mutex connectedMutex;
	std::condition_variable connectedCondition;
	std::vector<std::future<void>> sends;
	std::vector<std::thread> contenders;
	std::atomic<int> contenderStarted = 0;
	std::atomic<int> contenderCompleted = 0;
	std::shared_future<std::shared_ptr<rtc::impl::Certificate>> certificateFuture;
	bool success = false;
	string failure;

	auto cleanup = [&] {
		for (auto &pair : pairs) {
			pair.lowerA->release();
			pair.lowerB->release();
		}
		for (auto &send : sends)
			if (send.valid())
				send.wait();
		for (auto &thread : contenders)
			if (thread.joinable())
				thread.join();
		for (auto &pair : pairs) {
			if (pair.a)
				pair.a->close();
			if (pair.b)
				pair.b->close();
		}
		pairs.clear();
		certificateFuture = {};
		Cleanup().wait();
	};

	try {
		Configuration config;
		for (int i = 0; i < workerCount; ++i) {
			auto lowerA = std::make_shared<BlockingSctpLowerTransport>();
			auto lowerB = std::make_shared<BlockingSctpLowerTransport>();
			lowerA->setPeer(lowerB);
			lowerB->setPeer(lowerA);

			auto onState = [&](rtc::impl::Transport::State state) {
				if (state == rtc::impl::Transport::State::Connected) {
					connected.fetch_add(1);
					connectedCondition.notify_all();
				}
			};

			Pair pair;
			pair.lowerA = lowerA;
			pair.lowerB = lowerB;
			pair.a = std::make_shared<rtc::impl::SctpTransport>(
			    lowerA, config, rtc::impl::SctpTransport::Ports{}, nullptr, nullptr, onState);
			pair.b = std::make_shared<rtc::impl::SctpTransport>(
			    lowerB, config, rtc::impl::SctpTransport::Ports{}, nullptr, nullptr, onState);
			pairs.push_back(std::move(pair));
		}

		for (auto &pair : pairs) {
			pair.a->start();
			pair.b->start();
		}

		{
			std::unique_lock lock(connectedMutex);
			if (!connectedCondition.wait_for(lock, std::chrono::seconds(20), [&] {
				    return connected.load() == workerCount * 2;
			    })) {
				failure = "Timed out establishing all controlled SCTP associations";
			}
		}

		if (failure.empty()) {
			for (auto &pair : pairs)
				pair.lowerA->block();

			for (auto &pair : pairs) {
				auto transport = pair.a;
				sends.push_back(rtc::impl::enqueueThreadPoolTaskForTesting([transport] {
					if (!transport->send(rtc::make_message(1, rtc::Message::Binary, 0)))
						throw std::runtime_error("Controlled SCTP send was not accepted");
				}));
			}

			for (auto &pair : pairs) {
				if (!pair.lowerA->waitUntilEntered(std::chrono::seconds(10))) {
					failure = "A controlled SCTP send did not reach the blocked lower transport";
					break;
				}
			}
		}

		auto stats = rtc::impl::getThreadPoolStats();
		if (failure.empty() &&
		    (stats.workerCount != workerCount || stats.busyWorkerCount != workerCount)) {
			failure = "Blocked SCTP sends did not occupy all 16 thread-pool workers";
		}

		if (failure.empty()) {
			certificateFuture = rtc::impl::makeCertificateForTesting();
			stats = rtc::impl::getThreadPoolStats();
			if (stats.busyWorkerCount != workerCount || stats.queuedTaskCount < 1 ||
			    certificateFuture.wait_for(std::chrono::milliseconds(0)) != std::future_status::timeout) {
				failure = "Certificate task was not queued behind the blocked SCTP sends";
			}
		}

		if (failure.empty()) {
			for (auto &pair : pairs) {
				auto transport = pair.a;
				contenders.emplace_back([transport, &contenderStarted, &contenderCompleted] {
					contenderStarted.fetch_add(1);
					transport->flush();
					contenderCompleted.fetch_add(1);
				});
			}

			const auto contenderDeadline = std::chrono::steady_clock::now() +
			                               std::chrono::seconds(5);
			while (contenderStarted.load() != workerCount &&
			       std::chrono::steady_clock::now() < contenderDeadline)
				std::this_thread::yield();

			if (contenderStarted.load() != workerCount) {
				failure = "Not all SCTP lock contenders started";
			} else {
				std::this_thread::sleep_for(std::chrono::milliseconds(50));
				if (contenderCompleted.load() != 0)
					failure = "SCTP flush contenders unexpectedly bypassed the held send mutex";
			}
		}

		if (failure.empty()) {
			// Queue the normal SCTP close/flush work while every worker is blocked in
			// the lower transport. It must drain after the lower transport is released.
			for (auto &pair : pairs)
				pair.a->close();

			stats = rtc::impl::getThreadPoolStats();
			if (stats.queuedTaskCount < 1)
				failure = "SCTP close work was not queued while the workers were blocked";
		}
	} catch (const std::exception &e) {
		failure = e.what();
	}

	const auto blockedStats = rtc::impl::getThreadPoolStats();
	for (auto &pair : pairs) {
		pair.lowerA->release();
		pair.lowerB->release();
	}

	bool sendsCompleted = true;
	for (auto &send : sends) {
		if (send.valid() &&
		    send.wait_for(std::chrono::seconds(10)) != std::future_status::ready)
			sendsCompleted = false;
	}
	for (auto &send : sends) {
		if (send.valid()) {
			try {
				send.get();
			} catch (const std::exception &e) {
				if (failure.empty())
					failure = e.what();
			}
		}
	}
	for (auto &thread : contenders)
		if (thread.joinable())
			thread.join();

	bool certificateCompleted = true;
	if (certificateFuture.valid())
		certificateCompleted =
		    certificateFuture.wait_for(std::chrono::seconds(10)) == std::future_status::ready;

	if (!sendsCompleted && failure.empty())
		failure = "Blocked SCTP sends did not drain after releasing the lower transports";
	if (contenderCompleted.load() != contenderStarted.load() && failure.empty())
		failure = "SCTP flush contenders did not complete after releasing the send mutex";
	if (!certificateCompleted && failure.empty())
		failure = "Certificate task did not complete after an SCTP worker was released";
	if (certificateCompleted && certificateFuture.valid()) {
		try {
			certificateFuture.get();
		} catch (const std::exception &e) {
			if (failure.empty())
				failure = e.what();
		}
	}

	std::clog << "SCTP lower-transport starvation reproduction: workers="
	          << blockedStats.workerCount << ", busy=" << blockedStats.busyWorkerCount
	          << ", queued=" << blockedStats.queuedTaskCount
	          << ", lock_contenders=" << contenderStarted.load()
	          << ", lock_contenders_completed=" << contenderCompleted.load()
	          << ", certificate_completed=" << certificateCompleted << std::endl;

	for (auto &pair : pairs) {
		if (pair.a)
			pair.a->close();
		if (pair.b)
			pair.b->close();
	}
	pairs.clear();
	certificateFuture = {};
	Cleanup().wait();

	if (!failure.empty())
		return TestResult(false, failure);
	return TestResult(true);
}

TestResult test_sctp_teardown_stress() {
	InitLogger(LogLevel::Warning);
	Cleanup().wait();
	SetThreadPoolSize(16);

	constexpr int pairCount = 16;
	constexpr int senderCount = 3;
	constexpr int messagesPerSender = 8;
	constexpr int probeCount = 64;
	struct StateWait {
		std::atomic<int> connected = 0;
		std::atomic<int> opened = 0;
		std::atomic<int> received = 0;
		std::atomic<int> closed = 0;
		std::atomic<bool> sendFailed = false;
		std::mutex errorMutex;
		string sendError;
		std::mutex mutex;
		std::condition_variable condition;
	};
	auto state = std::make_shared<StateWait>();
	std::vector<std::shared_ptr<PeerConnection>> peers;
	std::vector<std::shared_ptr<DataChannel>> channels;
	std::vector<std::shared_ptr<DataChannel>> remoteChannels;
	std::mutex remoteChannelsMutex;

	for (int i = 0; i < pairCount; ++i) {
		Configuration config;
		config.bindAddress = "127.0.0.1";
		auto first = std::make_shared<PeerConnection>(config);
		auto second = std::make_shared<PeerConnection>(config);
		std::weak_ptr<PeerConnection> weakFirst = first;
		std::weak_ptr<PeerConnection> weakSecond = second;

		first->onLocalDescription([weakSecond](Description description) {
			if (auto peer = weakSecond.lock())
				peer->setRemoteDescription(string(description));
		});
		second->onLocalDescription([weakFirst](Description description) {
			if (auto peer = weakFirst.lock())
				peer->setRemoteDescription(string(description));
		});
		first->onLocalCandidate([weakSecond](Candidate candidate) {
			if (auto peer = weakSecond.lock())
				peer->addRemoteCandidate(string(candidate));
		});
		second->onLocalCandidate([weakFirst](Candidate candidate) {
			if (auto peer = weakFirst.lock())
				peer->addRemoteCandidate(string(candidate));
		});

		auto onState = [state](PeerConnection::State peerState) {
			if (peerState == PeerConnection::State::Connected) {
				++state->connected;
				state->condition.notify_all();
			}
		};
		first->onStateChange(onState);
		second->onStateChange(onState);
		second->onDataChannel([state, &remoteChannels, &remoteChannelsMutex](
		                         shared_ptr<DataChannel> channel) {
			channel->onMessage([state](variant<binary, string>) {
				++state->received;
				state->condition.notify_all();
			});
			channel->onClosed([state] {
				++state->closed;
				state->condition.notify_all();
			});
			std::lock_guard lock(remoteChannelsMutex);
			remoteChannels.push_back(std::move(channel));
		});

		auto channel = first->createDataChannel("sctp-init-stress");
		channel->onOpen([state] {
			++state->opened;
			state->condition.notify_all();
		});
		channel->onClosed([state] {
			++state->closed;
			state->condition.notify_all();
		});
		channels.push_back(std::move(channel));
		peers.push_back(std::move(first));
		peers.push_back(std::move(second));
	}

	auto waitFor = [&](auto predicate, const char *failure) {
		std::unique_lock lock(state->mutex);
		if (!state->condition.wait_for(lock, 30s, predicate)) {
			for (auto const& peer : peers)
				peer->close();
			return TestResult(false, string(failure) + ": connected=" + to_string(state->connected.load()) +
				", opened=" + to_string(state->opened.load()) +
				", received=" + to_string(state->received.load()));
		}
		return TestResult(true);
	};

	auto const negotiated = waitFor([&] {
		return state->connected == pairCount * 2 && state->opened == pairCount;
	}, "Timed out during concurrent SCTP negotiation");
	if (negotiated.success == false)
		return negotiated;

	std::vector<std::thread> senders;
	for (auto const& channel : channels) {
		for (int i = 0; i < senderCount; ++i) {
			senders.emplace_back([state, channel, messagesPerSender] {
				string payload(16 * 1024, 'x');
				try {
					for (int n = 0; n < messagesPerSender; ++n)
						channel->send(payload);
				} catch (const std::exception &e) {
					state->sendFailed = true;
					std::lock_guard lock(state->errorMutex);
					state->sendError = e.what();
				}
			});
		}
	}
	for (auto& sender : senders)
		sender.join();

	if (state->sendFailed) {
		for (auto const& peer : peers)
			peer->close();
		return TestResult(false, "Concurrent SCTP send failed: " + state->sendError);
	}

	auto const delivered = waitFor([&] {
		return state->received == pairCount * senderCount * messagesPerSender;
	}, "Timed out during concurrent SCTP data delivery");
	if (!delivered.success)
		return delivered;

	auto const localOffer = peers.front()->localDescription();
	if (!localOffer)
		return TestResult(false, "Initial peer did not produce a local offer");
	string remoteOffer = string(*localOffer);

	std::atomic<bool> startRace = false;
	std::vector<std::thread> closers;
	for (auto const& channel : channels) {
		closers.emplace_back([channel, &startRace] {
			while (!startRace.load())
				std::this_thread::yield();
			channel->close();
		});
	}
	std::vector<std::thread> destroyers;
	for (auto& peer : peers) {
		auto connection = std::move(peer);
		destroyers.emplace_back([connection = std::move(connection), &startRace]() mutable {
			while (!startRace.load())
				std::this_thread::yield();
			connection.reset();
		});
	}
	peers.clear();

	std::atomic<int> offersCompleted = 0;
	std::mutex offerErrorMutex;
	string offerError;
	std::vector<std::thread> offerThreads;
	for (int i = 0; i < probeCount; ++i) {
		offerThreads.emplace_back([&remoteOffer, &offersCompleted, &offerError, &offerErrorMutex, &startRace] {
			while (!startRace.load())
				std::this_thread::yield();
			try {
				Configuration config;
				config.bindAddress = "127.0.0.1";
				auto peer = std::make_shared<PeerConnection>(config);
				peer->setRemoteDescription(remoteOffer);
				peer->close();
			} catch (const std::exception &e) {
				std::lock_guard lock(offerErrorMutex);
				offerError = e.what();
			}
			++offersCompleted;
		});
	}
	startRace = true;

	auto const saturationDeadline = std::chrono::steady_clock::now() + 5s;
	int maxBusyWorkers = 0;
	std::size_t maxQueuedTasks = 0;
	std::chrono::steady_clock::duration saturatedDuration{};
	std::chrono::steady_clock::duration longestSaturation{};
	auto saturationStart = std::chrono::steady_clock::time_point{};
	while (std::chrono::steady_clock::now() < saturationDeadline) {
		auto const now = std::chrono::steady_clock::now();
		auto const stats = rtc::impl::getThreadPoolStats();
		maxBusyWorkers = std::max(maxBusyWorkers, stats.busyWorkerCount);
		maxQueuedTasks = std::max(maxQueuedTasks, stats.queuedTaskCount);
		if (stats.workerCount > 0 && stats.busyWorkerCount == stats.workerCount &&
		    stats.queuedTaskCount > 0) {
			if (saturationStart == std::chrono::steady_clock::time_point{})
				saturationStart = now;
		} else if (saturationStart != std::chrono::steady_clock::time_point{}) {
			auto const duration = now - saturationStart;
			saturatedDuration += duration;
			longestSaturation = std::max(longestSaturation, duration);
			saturationStart = {};
		}
		this_thread::sleep_for(1ms);
	}
	if (saturationStart != std::chrono::steady_clock::time_point{}) {
		auto const duration = std::chrono::steady_clock::now() - saturationStart;
		saturatedDuration += duration;
		longestSaturation = std::max(longestSaturation, duration);
	}
	auto const finalStats = rtc::impl::getThreadPoolStats();
	maxBusyWorkers = std::max(maxBusyWorkers, finalStats.busyWorkerCount);
	maxQueuedTasks = std::max(maxQueuedTasks, finalStats.queuedTaskCount);
	std::clog << "SCTP stress pool metrics: workers=" << finalStats.workerCount
	             << ", max_busy=" << maxBusyWorkers
	             << ", max_queued=" << maxQueuedTasks
	             << ", saturated_ms="
	             << std::chrono::duration_cast<std::chrono::milliseconds>(saturatedDuration).count()
	             << ", longest_saturation_ms="
	             << std::chrono::duration_cast<std::chrono::milliseconds>(longestSaturation).count()
	             << ", offers_completed=" << offersCompleted.load();

	for (auto& thread : closers)
		thread.join();
	for (auto& thread : offerThreads)
		thread.join();
	for (auto& thread : destroyers)
		thread.join();

	auto const allChannelsClosed = waitFor([&] {
		return state->closed == pairCount * 2;
	}, "Timed out waiting for data-channel close callbacks");
	channels.clear();
	remoteChannels.clear();


	if (offersCompleted != probeCount)
		return TestResult(false, "Remote-offer processing did not complete for every probe");
	if (!offerError.empty())
		return TestResult(false, "Remote-offer probe failed: " + offerError);
	if (!allChannelsClosed.success)
		return allChannelsClosed;
	if (finalStats.workerCount != 16)
		return TestResult(false, "Thread pool worker count changed during SCTP stress test");
	return TestResult(true);
}

TestResult test_connectivity(bool signal_wrong_fingerprint) {
	InitLogger(LogLevel::Debug);

	Configuration config1;
	// STUN server example (not necessary to connect locally)
	config1.iceServers.emplace_back("stun:stun.l.google.com:19302");
	// Custom MTU example
	config1.mtu = 1500;
	// Custom max message size
	config1.maxMessageSize = CUSTOM_MAX_MESSAGE_SIZE;

	PeerConnection pc1(config1);

	Configuration config2;
	// STUN server example (not necessary to connect locally)
	config2.iceServers.emplace_back("stun:stun.l.google.com:19302");
	// Custom MTU example
	config2.mtu = 1500;
	// Custom max message size
	config2.maxMessageSize = CUSTOM_MAX_MESSAGE_SIZE;
	// Port range example
	config2.portRangeBegin = 5000;
	config2.portRangeEnd = 6000;

	PeerConnection pc2(config2);

	pc1.onLocalDescription([&pc2, signal_wrong_fingerprint](Description sdp) {
		cout << "Description 1: " << sdp << endl;
		if (signal_wrong_fingerprint) {
			auto f = sdp.fingerprint();
			if (f.has_value()) {
				auto& c = f.value().value[0];
				if (c == 'F' || c == 'f') c = '0'; else c++;
				sdp.setFingerprint(f.value());
			}
		}
		pc2.setRemoteDescription(string(sdp));
	});

	pc1.onLocalCandidate([&pc2](Candidate candidate) {
		cout << "Candidate 1: " << candidate << endl;
		pc2.addRemoteCandidate(string(candidate));
	});

	pc1.onStateChange([](PeerConnection::State state) { cout << "State 1: " << state << endl; });

	pc1.onIceStateChange([](PeerConnection::IceState state) {
		cout << "ICE state 1: " << state << endl;
	});

	pc1.onGatheringStateChange([](PeerConnection::GatheringState state) {
		cout << "Gathering state 1: " << state << endl;
	});

	pc1.onSignalingStateChange([](PeerConnection::SignalingState state) {
		cout << "Signaling state 1: " << state << endl;
	});

	pc2.onLocalDescription([&pc1](Description sdp) {
		cout << "Description 2: " << sdp << endl;
		pc1.setRemoteDescription(string(sdp));
	});

	pc2.onLocalCandidate([&pc1](Candidate candidate) {
		cout << "Candidate 2: " << candidate << endl;
		pc1.addRemoteCandidate(string(candidate));
	});

	pc2.onStateChange([](PeerConnection::State state) { cout << "State 2: " << state << endl; });

	pc2.onIceStateChange([](PeerConnection::IceState state) {
		cout << "ICE state 2: " << state << endl;
	});

	pc2.onGatheringStateChange([](PeerConnection::GatheringState state) {
		cout << "Gathering state 2: " << state << endl;
	});

	pc2.onSignalingStateChange([](PeerConnection::SignalingState state) {
		cout << "Signaling state 2: " << state << endl;
	});

	shared_ptr<DataChannel> dc2;
	pc2.onDataChannel([&dc2](shared_ptr<DataChannel> dc) {
		cout << "DataChannel 2: Received with label \"" << dc->label() << "\"" << endl;

		dc->onOpen([wdc = make_weak_ptr(dc)]() {
			if (auto dc = wdc.lock()) {
				cout << "DataChannel 2: Open" << endl;
				dc->send("Hello from 2");
			}
		});

		dc->onClosed([]() { cout << "DataChannel 2: Closed" << endl; });

		dc->onMessage([](variant<binary, string> message) {
			if (holds_alternative<string>(message)) {
				cout << "Message 2: " << get<string>(message) << endl;
			}
		});

		std::atomic_store(&dc2, dc);
	});

	auto dc1 = pc1.createDataChannel("test");

	if (dc1->id().has_value())
		return TestResult(false, "DataChannel stream id assigned before connection");

	dc1->onOpen([wdc1 = make_weak_ptr(dc1)]() {
		if (auto dc1 = wdc1.lock()) {
			cout << "DataChannel 1: Open" << endl;
			dc1->send("Hello from 1");
		}
	});

	dc1->onClosed([]() { cout << "DataChannel 1: Closed" << endl; });

	dc1->onMessage([](const variant<binary, string> &message) {
		if (holds_alternative<string>(message)) {
			cout << "Message 1: " << get<string>(message) << endl;
		}
	});

	// Wait a bit
	int attempts = 10;
	shared_ptr<DataChannel> adc2;
	while ((!(adc2 = std::atomic_load(&dc2)) || !adc2->isOpen() || !dc1->isOpen()) && attempts--)
		this_thread::sleep_for(1s);

	if (pc1.state() != PeerConnection::State::Connected ||
	    pc2.state() != PeerConnection::State::Connected) {
		if (signal_wrong_fingerprint) {
			return TestResult(true);
		} else {
			return TestResult(false, "PeerConnection is not connected");
		}
	}

	if ((pc1.iceState() != PeerConnection::IceState::Connected &&
	     pc1.iceState() != PeerConnection::IceState::Completed) ||
	    (pc2.iceState() != PeerConnection::IceState::Connected &&
	     pc2.iceState() != PeerConnection::IceState::Completed))
		return TestResult(false, "ICE is not connected");

	if (!adc2 || !adc2->isOpen() || !dc1->isOpen())
		return TestResult(false, "DataChannel is not open");

	if (adc2->label() != "test")
		return TestResult(false, "Wrong DataChannel label");

	if (dc1->maxMessageSize() != CUSTOM_MAX_MESSAGE_SIZE ||
	    dc2->maxMessageSize() != CUSTOM_MAX_MESSAGE_SIZE)
		return TestResult(false, "DataChannel max message size is incorrect");

	if (!dc1->id().has_value())
		return TestResult(false, "DataChannel stream id is not assigned");

	if (dc1->id().value() != adc2->id().value())
		return TestResult(false, "DataChannel stream ids do not match");

	if (auto addr = pc1.localAddress())
		cout << "Local address 1:  " << *addr << endl;
	if (auto addr = pc1.remoteAddress())
		cout << "Remote address 1: " << *addr << endl;
	if (auto addr = pc2.localAddress())
		cout << "Local address 2:  " << *addr << endl;
	if (auto addr = pc2.remoteAddress())
		cout << "Remote address 2: " << *addr << endl;

	Candidate local, remote;
	if (pc1.getSelectedCandidatePair(&local, &remote)) {
		cout << "Local candidate 1:  " << local << endl;
		cout << "Remote candidate 1: " << remote << endl;
	}
	if (pc2.getSelectedCandidatePair(&local, &remote)) {
		cout << "Local candidate 2:  " << local << endl;
		cout << "Remote candidate 2: " << remote << endl;
	}

	// Try to open a second data channel with another label
	shared_ptr<DataChannel> second2;
	pc2.onDataChannel([&second2](shared_ptr<DataChannel> dc) {
		cout << "Second DataChannel 2: Received with label \"" << dc->label() << "\"" << endl;

		dc->onOpen([wdc = make_weak_ptr(dc)]() {
			if (auto dc = wdc.lock())
				dc->send("Second hello from 2");
		});

		dc->onMessage([](variant<binary, string> message) {
			if (holds_alternative<string>(message)) {
				cout << "Second Message 2: " << get<string>(message) << endl;
			}
		});

		std::atomic_store(&second2, dc);
	});

	auto second1 = pc1.createDataChannel("second");

	if (!second1->id().has_value())
		throw std::runtime_error("Second DataChannel stream id is not assigned");

	second1->onOpen([wsecond1 = make_weak_ptr(second1)]() {
		if (auto second1 = wsecond1.lock()) {
			cout << "Second DataChannel 1: Open" << endl;
			second1->send("Second hello from 1");
		}
	});

	second1->onClosed([]() { cout << "Second DataChannel 1: Closed" << endl; });

	second1->onMessage([](const variant<binary, string> &message) {
		if (holds_alternative<string>(message)) {
			cout << "Second Message 1: " << get<string>(message) << endl;
		}
	});

	// Wait a bit
	attempts = 10;
	shared_ptr<DataChannel> asecond2;
	while (
	    (!(asecond2 = std::atomic_load(&second2)) || !asecond2->isOpen() || !second1->isOpen()) &&
	    attempts--)
		this_thread::sleep_for(1s);

	if (!asecond2 || !asecond2->isOpen() || !second1->isOpen())
		return TestResult(false, "Second DataChannel is not open");

	if (asecond2->label() != "second")
		return TestResult(false, "Wrong second DataChannel label");

	if (!second2->id().has_value() || !asecond2->id().has_value())
		return TestResult(false, "Second DataChannel stream id is not assigned");

	if (second2->id().value() != asecond2->id().value())
		return TestResult(false, "Second DataChannel stream ids do not match");

	// Delay close of peer 2 to check closing works properly
	pc1.close();
	this_thread::sleep_for(1s);
	pc2.close();
	this_thread::sleep_for(1s);

	return TestResult(true);
}

const char* key_pem =
"-----BEGIN PRIVATE KEY-----\n"
"MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg3bbuT2SjSlMZH/J1\n"
"vHwmF0Blb/DBc/v7f1Za9GPUXHmhRANCAATDpmYxZozjVw6xlERNjJJGgfY3bEmj\n"
"xAKFRq3nbxbDHvMEs34u9HntMZWJ0hp3GUC+Ax7JHTv3cYqSaAg2SpR4\n"
"-----END PRIVATE KEY-----\n";

const char* cert_pem =
"-----BEGIN CERTIFICATE-----\n"
"MIIBgjCCASigAwIBAgIJAPMXEoZXOaDEMAoGCCqGSM49BAMCMEoxDzANBgNVBAMM\n"
"BmNhLmNvbTELMAkGA1UEBhMCVVMxCzAJBgNVBAcMAkNBMRAwDgYDVQQKDAdleGFt\n"
"cGxlMQswCQYDVQQIDAJDQTAeFw0yNDA1MDUxNjAzMjFaFw0yNDA4MTMxNjAzMjFa\n"
"MDExCzAJBgNVBAYTAkNOMRAwDgYDVQQKDAdiYW96LmNuMRAwDgYDVQQDDAdiYW96\n"
"Lm1lMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEw6ZmMWaM41cOsZRETYySRoH2\n"
"N2xJo8QChUat528Wwx7zBLN+LvR57TGVidIadxlAvgMeyR0793GKkmgINkqUeKMQ\n"
"MA4wDAYDVR0TAQH/BAIwADAKBggqhkjOPQQDAgNIADBFAiAPNldqGJHryfjPFyX3\n"
"zfHHWlO7xSDTzdyoxzroFdwy+gIhAKmZizEVvDlBiIe+3ptCArU3dbp+bzLynTcr\n"
"Ma9ayzQy\n"
"-----END CERTIFICATE-----\n";

TestResult test_pem() {
	InitLogger(LogLevel::Debug);

	Configuration config1;

	config1.certificatePemFile = cert_pem;
	config1.keyPemFile = key_pem;

	PeerConnection pc1(config1);
	atomic_bool done;
	string f;

	pc1.onLocalDescription([&done, &f](Description sdp) {
		f = sdp.fingerprint().value().value;
		done = true;
	});

	auto dc1 = pc1.createDataChannel("test");

	// Wait a bit
	int attempts = 10;
	while (!done && attempts--)
		this_thread::sleep_for(1s);

	cout << "Fingerprint: " << f << endl;

	if (f != "07:E5:6F:2A:1A:0C:2C:32:0E:C1:C3:9C:34:5A:78:4E:A5:8B:32:05:D1:57:D6:F4:E7:02:41:12:"
	         "E6:01:C6:8F")
		return TestResult(false, "The fingerprint of the specified certificate do not match");

	return TestResult(true);
}
