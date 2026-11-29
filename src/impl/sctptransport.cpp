/**
 * Copyright (c) 2019 Paul-Louis Ageneau
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#include "sctptransport.hpp"
#include "dtlstransport.hpp"
#include "internals.hpp"
#include "logcounter.hpp"
#include "utils.hpp"
#ifdef RTC_ENABLE_INTERNAL_TESTS
#include "threadpooldiagnostics.hpp"
#endif

#include <algorithm>
#include <chrono>
#include <cstdarg>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <future>
#include <mutex>
#include <cstdio>
#include <exception>
#include <functional>
#include <iostream>
#include <limits>
#include <shared_mutex>
#include <thread>
#include <unordered_set>
#include <vector>

// RFC 8831: SCTP MUST support performing Path MTU discovery without relying on ICMP or ICMPv6 as
// specified in [RFC4821] by using probing messages specified in [RFC4820].
// See https://www.rfc-editor.org/rfc/rfc8831.html#section-5
//
// However, usrsctp does not implement Path MTU discovery, so we need to disable it for now.
// See https://github.com/sctplab/usrsctp/issues/205
#define USE_PMTUD 0

// TODO: When Path MTU discovery is supported, it needs to be enabled with libjuice as ICE backend
// on all platforms except Mac OS where the Don't Fragment (DF) flag can't be set:
/*
#if !USE_NICE
#ifndef __APPLE__
// libjuice enables Linux path MTU discovery or sets the DF flag
#define USE_PMTUD 1
#else
// Setting the DF flag is not available on Mac OS
#define USE_PMTUD 0
#endif
#else // USE_NICE == 1
#define USE_PMTUD 0
#endif
*/

using namespace std::chrono_literals;
using namespace std::chrono;

namespace rtc::impl {

namespace {
class TimedSendLock {
public:
	TimedSendLock(std::recursive_mutex &mutex, const char *operation,
	              std::atomic<std::uint64_t> &owner, std::atomic<unsigned int> &depth,
	              std::atomic<std::int64_t> &acquiredNs, std::atomic<const char *> &ownerOperation)
	    : m_operation(operation), m_waitStart(steady_clock::now()), m_lock(mutex, std::defer_lock),
	      m_owner(owner), m_depth(depth), m_acquiredNs(acquiredNs), m_ownerOperation(ownerOperation) {
		if (!m_lock.try_lock()) {
			auto const ownerId = m_owner.load();
			auto const ownerOp = m_ownerOperation.load();
			auto const acquiredNs = m_acquiredNs.load();
			auto const heldNs = acquiredNs ? nowNs() - acquiredNs : 0;
			PLOG_WARNING << "SCTP send mutex contended, operation=" << m_operation
			             << ", thread=" << std::this_thread::get_id()
			             << ", owner=" << ownerId << ", owner_operation="
			             << (ownerOp ? ownerOp : "unknown")
			             << ", owner_held_us=" << heldNs / 1000;
			m_lock.lock();
		}
		m_acquired = steady_clock::now();
		auto const depthBefore = m_depth.fetch_add(1);
		if (depthBefore == 0) {
			m_owner.store(std::hash<std::thread::id>{}(std::this_thread::get_id()));
			m_ownerOperation.store(m_operation);
			m_acquiredNs.store(nowNs());
		}
		auto const wait = duration_cast<microseconds>(m_acquired - m_waitStart).count();
		if (wait >= 1000) {
			PLOG_WARNING << "SCTP send mutex wait=" << wait << "us, operation=" << m_operation
			             << ", thread=" << std::this_thread::get_id();
		}
	}

	~TimedSendLock() {
		auto const held = duration_cast<microseconds>(steady_clock::now() - m_acquired).count();
		if (held >= 1000) {
			PLOG_WARNING << "SCTP send mutex held=" << held << "us, operation=" << m_operation
			             << ", thread=" << std::this_thread::get_id();
		}
		if (m_depth.fetch_sub(1) == 1) {
			m_owner.store(0);
			m_ownerOperation.store(nullptr);
			m_acquiredNs.store(0);
		}
	}

private:
	static std::int64_t nowNs() {
		return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
	}

	const char *m_operation;
	steady_clock::time_point m_waitStart;
	std::unique_lock<std::recursive_mutex> m_lock;
	steady_clock::time_point m_acquired;
	std::atomic<uint64_t> &m_owner;
	std::atomic<unsigned int> &m_depth;
	std::atomic<int64_t> &m_acquiredNs;
	std::atomic<const char *> &m_ownerOperation;
};
} // namespace

using utils::to_uint16;
using utils::to_uint32;

static LogCounter COUNTER_UNKNOWN_PPID(plog::warning,
                                       "Number of SCTP packets received with an unknown PPID");

class SctpTransport::InstancesSet {
public:
	void insert(SctpTransport *instance) {
		std::unique_lock lock(mMutex);
		mSet.insert(instance);
	}

	void erase(SctpTransport *instance) {
		std::unique_lock lock(mMutex);
		mSet.erase(instance);
	}

	using shared_lock = std::shared_lock<std::shared_mutex>;
	optional<shared_lock> lock(SctpTransport *instance) noexcept {
		auto const start = steady_clock::now();
		shared_lock lock(mMutex);
		auto const wait = duration_cast<microseconds>(steady_clock::now() - start).count();
		if (wait >= 1000) {
			PLOG_WARNING << "SCTP instances lock wait_us=" << wait
			             << ", instance=" << instance
			             << ", thread=" << std::this_thread::get_id();
		}
		return mSet.find(instance) != mSet.end() ? std::make_optional(std::move(lock)) : nullopt;
	}

private:
	std::unordered_set<SctpTransport *> mSet;
	std::shared_mutex mMutex;
};

SctpTransport::InstancesSet* SctpTransport::Instances = nullptr;

void SctpTransport::Init() {
	usrsctp_init(0, SctpTransport::WriteCallback, SctpTransport::DebugCallback);
	usrsctp_sysctl_set_sctp_pr_enable(1);  // Enable Partial Reliability Extension (RFC 3758)
	usrsctp_sysctl_set_sctp_ecn_enable(0); // Disable Explicit Congestion Notification
#ifndef SCTP_ACCEPT_ZERO_CHECKSUM
	usrsctp_enable_crc32c_offload(); // We'll compute CRC32 only for outgoing packets
#endif
#ifdef SCTP_DEBUG
	usrsctp_sysctl_set_sctp_debug_on(SCTP_DEBUG_ALL);
#endif

	Instances = new InstancesSet;
}

void SctpTransport::SetSettings(const SctpSettings &s) {
	// The send and receive window size of usrsctp is 256KiB, which is too small for realistic RTTs,
	// therefore we increase it to 1MiB by default for better performance.
	// See https://bugzilla.mozilla.org/show_bug.cgi?id=1051685
	usrsctp_sysctl_set_sctp_recvspace(to_uint32(s.recvBufferSize.value_or(1024 * 1024)));
	usrsctp_sysctl_set_sctp_sendspace(to_uint32(s.sendBufferSize.value_or(1024 * 1024)));

	// Increase maximum chunks number on queue to 10K by default
	usrsctp_sysctl_set_sctp_max_chunks_on_queue(to_uint32(s.maxChunksOnQueue.value_or(10 * 1024)));

	// Increase initial congestion window size to 10 MTUs (RFC 6928) by default
	usrsctp_sysctl_set_sctp_initial_cwnd(to_uint32(s.initialCongestionWindow.value_or(10)));

	// Set max burst to 10 MTUs by default (max burst is initially 0, meaning disabled)
	usrsctp_sysctl_set_sctp_max_burst_default(to_uint32(s.maxBurst.value_or(10)));

	// Use standard SCTP congestion control (RFC 4960) by default
	// See https://github.com/paullouisageneau/libdatachannel/issues/354
	usrsctp_sysctl_set_sctp_default_cc_module(to_uint32(s.congestionControlModule.value_or(0)));

	// Reduce SACK delay to 20ms by default (the recommended default value from RFC 4960 is 200ms)
	usrsctp_sysctl_set_sctp_delayed_sack_time_default(
	    to_uint32(s.delayedSackTime.value_or(20ms).count()));

	// RTO settings
	// RFC 2988 recommends a 1s min RTO, which is very high, but TCP on Linux has a 200ms min RTO
	usrsctp_sysctl_set_sctp_rto_min_default(
	    to_uint32(s.minRetransmitTimeout.value_or(200ms).count()));
	// Set only 10s as max RTO instead of 60s for shorter connection timeout
	usrsctp_sysctl_set_sctp_rto_max_default(
	    to_uint32(s.maxRetransmitTimeout.value_or(10000ms).count()));
	usrsctp_sysctl_set_sctp_init_rto_max_default(
	    to_uint32(s.maxRetransmitTimeout.value_or(10000ms).count()));
	// Still set 1s as initial RTO
	usrsctp_sysctl_set_sctp_rto_initial_default(
	    to_uint32(s.initialRetransmitTimeout.value_or(1000ms).count()));

	// RTX settings
	// 5 retransmissions instead of 8 to shorten the backoff for shorter connection timeout
	auto maxRtx = to_uint32(s.maxRetransmitAttempts.value_or(5));
	usrsctp_sysctl_set_sctp_init_rtx_max_default(maxRtx);
	usrsctp_sysctl_set_sctp_assoc_rtx_max_default(maxRtx);
	usrsctp_sysctl_set_sctp_path_rtx_max_default(maxRtx); // single path

	// Heartbeat interval
	usrsctp_sysctl_set_sctp_heartbeat_interval_default(
	    to_uint32(s.heartbeatInterval.value_or(10000ms).count()));
}

void SctpTransport::Cleanup() {
	while (usrsctp_finish())
		std::this_thread::sleep_for(100ms);

	delete Instances;
	Instances = nullptr;
}

SctpTransport::SctpTransport(shared_ptr<Transport> lower, const Configuration &config, Ports ports,
                             message_callback recvCallback, amount_callback bufferedAmountCallback,
                             state_callback stateChangeCallback)
    : Transport(lower, std::move(stateChangeCallback)),
      mMaxMessageSize(config.maxMessageSize.value_or(DEFAULT_LOCAL_MAX_MESSAGE_SIZE)),
      mPorts(std::move(ports)), mSendQueue(0, message_size_func),
      mBufferedAmountCallback(std::move(bufferedAmountCallback)) {
	onRecv(std::move(recvCallback));

	PLOG_DEBUG << "Initializing SCTP transport";

	mSock = usrsctp_socket(AF_CONN, SOCK_STREAM, IPPROTO_SCTP, nullptr, nullptr, 0, nullptr);
	if (!mSock)
		throw std::runtime_error("Could not create SCTP socket, errno=" + std::to_string(errno));

	usrsctp_set_upcall(mSock, &SctpTransport::UpcallCallback, this);

	if (usrsctp_set_non_blocking(mSock, 1))
		throw std::runtime_error("Unable to set non-blocking mode, errno=" + std::to_string(errno));

	// SCTP must stop sending after the lower layer is shut down, so disable linger
	struct linger sol = {};
	sol.l_onoff = 1;
	sol.l_linger = 0;
	if (usrsctp_setsockopt(mSock, SOL_SOCKET, SO_LINGER, &sol, sizeof(sol)))
		throw std::runtime_error("Could not set socket option SO_LINGER, errno=" +
		                         std::to_string(errno));

	struct sctp_assoc_value av = {};
	av.assoc_id = SCTP_ALL_ASSOC;
	av.assoc_value = 1;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_ENABLE_STREAM_RESET, &av, sizeof(av)))
		throw std::runtime_error("Could not set socket option SCTP_ENABLE_STREAM_RESET, errno=" +
		                         std::to_string(errno));
	int on = 1;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_RECVRCVINFO, &on, sizeof(on)))
		throw std::runtime_error("Could set socket option SCTP_RECVRCVINFO, errno=" +
		                         std::to_string(errno));

	struct sctp_event se = {};
	se.se_assoc_id = SCTP_ALL_ASSOC;
	se.se_on = 1;
	se.se_type = SCTP_ASSOC_CHANGE;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_EVENT, &se, sizeof(se)))
		throw std::runtime_error("Could not subscribe to event SCTP_ASSOC_CHANGE, errno=" +
		                         std::to_string(errno));
	se.se_type = SCTP_SENDER_DRY_EVENT;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_EVENT, &se, sizeof(se)))
		throw std::runtime_error("Could not subscribe to event SCTP_SENDER_DRY_EVENT, errno=" +
		                         std::to_string(errno));
	se.se_type = SCTP_STREAM_RESET_EVENT;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_EVENT, &se, sizeof(se)))
		throw std::runtime_error("Could not subscribe to event SCTP_STREAM_RESET_EVENT, errno=" +
		                         std::to_string(errno));

	// RFC 8831 6.6. Transferring User Data on a Data Channel
	// The sender SHOULD disable the Nagle algorithm (see [RFC1122) to minimize the latency
	// See https://www.rfc-editor.org/rfc/rfc8831.html#section-6.6
	int nodelay = 1;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_NODELAY, &nodelay, sizeof(nodelay)))
		throw std::runtime_error("Could not set socket option SCTP_NODELAY, errno=" +
		                         std::to_string(errno));

	struct sctp_paddrparams spp = {};
	// Enable SCTP heartbeats
	spp.spp_flags = SPP_HB_ENABLE;

	// RFC 8261 5. DTLS considerations:
	// If path MTU discovery is performed by the SCTP layer and IPv4 is used as the network-layer
	// protocol, the DTLS implementation SHOULD allow the DTLS user to enforce that the
	// corresponding IPv4 packet is sent with the Don't Fragment (DF) bit set. If controlling the DF
	// bit is not possible (for example, due to implementation restrictions), a safe value for the
	// path MTU has to be used by the SCTP stack. It is RECOMMENDED that the safe value not exceed
	// 1200 bytes.
	// See https://www.rfc-editor.org/rfc/rfc8261.html#section-5
#if USE_PMTUD
	if (!config.mtu.has_value()) {
#else
	if (false) {
#endif
		// Enable SCTP path MTU discovery
		spp.spp_flags |= SPP_PMTUD_ENABLE;
		PLOG_VERBOSE << "Path MTU discovery enabled";

	} else {
		// Fall back to a safe MTU value.
		spp.spp_flags |= SPP_PMTUD_DISABLE;
		// The MTU value provided specifies the space available for chunks in the
		// packet, so we also subtract the SCTP header size.
		size_t pmtu = config.mtu.value_or(DEFAULT_MTU) - 12 - 48 - 8 - 40; // SCTP/DTLS/UDP/IPv6
		spp.spp_pathmtu = to_uint32(pmtu);
		PLOG_VERBOSE << "Path MTU discovery disabled, SCTP MTU set to " << pmtu;
	}

	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_PEER_ADDR_PARAMS, &spp, sizeof(spp)))
		throw std::runtime_error("Could not set socket option SCTP_PEER_ADDR_PARAMS, errno=" +
		                         std::to_string(errno));

	// RFC 8831 6.2. SCTP Association Management
	// The number of streams negotiated during SCTP association setup SHOULD be 65535, which is the
	// maximum number of streams that can be negotiated during the association setup.
	// See https://www.rfc-editor.org/rfc/rfc8831.html#section-6.2
	// However, usrsctp allocates tables to hold the stream states. For 65535 streams, it results in
	// the waste of a few MBs for each association. Therefore, we use a lower limit to save memory.
	// See https://github.com/sctplab/usrsctp/issues/121
	struct sctp_initmsg sinit = {};
	sinit.sinit_num_ostreams = MAX_SCTP_STREAMS_COUNT;
	sinit.sinit_max_instreams = MAX_SCTP_STREAMS_COUNT;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_INITMSG, &sinit, sizeof(sinit)))
		throw std::runtime_error("Could not set socket option SCTP_INITMSG, errno=" +
		                         std::to_string(errno));

	// Prevent fragmented interleave of messages (i.e. level 0), see RFC 6458 section 8.1.20.
	// Unless the user has set the fragmentation interleave level to 0, notifications
	// may also be interleaved with partially delivered messages.
	int level = 0;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_FRAGMENT_INTERLEAVE, &level, sizeof(level)))
		throw std::runtime_error("Could not disable SCTP fragmented interleave, errno=" +
		                         std::to_string(errno));

#ifdef SCTP_ACCEPT_ZERO_CHECKSUM // not available in usrsctp v0.9.5.0
	// When using SCTP over DTLS, the data integrity is ensured by DTLS. Therefore, there's no
	// need to check CRC32c additionally when receiving. See
	// https://datatracker.ietf.org/doc/html/draft-ietf-tsvwg-sctp-zero-checksum
	int edmid = SCTP_EDMID_LOWER_LAYER_DTLS;
	if (usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_ACCEPT_ZERO_CHECKSUM, &edmid, sizeof(edmid)))
		throw std::runtime_error("Could set socket option SCTP_ACCEPT_ZERO_CHECKSUM, errno=" +
		                         std::to_string(errno));
#endif

	int rcvBuf = 0;
	socklen_t rcvBufLen = sizeof(rcvBuf);
	if (usrsctp_getsockopt(mSock, SOL_SOCKET, SO_RCVBUF, &rcvBuf, &rcvBufLen))
		throw std::runtime_error("Could not get SCTP recv buffer size, errno=" +
		                         std::to_string(errno));
	int sndBuf = 0;
	socklen_t sndBufLen = sizeof(sndBuf);
	if (usrsctp_getsockopt(mSock, SOL_SOCKET, SO_SNDBUF, &sndBuf, &sndBufLen))
		throw std::runtime_error("Could not get SCTP send buffer size, errno=" +
		                         std::to_string(errno));

	// Ensure the buffer is also large enough to accomodate the largest messages
	const int minBuf = int(std::min(mMaxMessageSize, size_t(std::numeric_limits<int>::max())));
	rcvBuf = std::max(rcvBuf, minBuf);
	sndBuf = std::max(sndBuf, minBuf);

	if (usrsctp_setsockopt(mSock, SOL_SOCKET, SO_RCVBUF, &rcvBuf, sizeof(rcvBuf)))
		throw std::runtime_error("Could not set SCTP recv buffer size, errno=" +
		                         std::to_string(errno));

	if (usrsctp_setsockopt(mSock, SOL_SOCKET, SO_SNDBUF, &sndBuf, sizeof(sndBuf)))
		throw std::runtime_error("Could not set SCTP send buffer size, errno=" +
		                         std::to_string(errno));

	usrsctp_register_address(this);
	Instances->insert(this);
}

SctpTransport::~SctpTransport() {
	PLOG_DEBUG << "Destroying SCTP transport";

	mProcessor.join(); // if we are here, the processor must be empty

	// Before unregistering incoming() from the lower layer, we need to make sure the thread from
	// lower layers is not blocked in incoming() by the WrittenOnce condition.
	mWrittenOnce = true;
	mWrittenCondition.notify_all();

	unregisterIncoming();

	usrsctp_close(mSock);

	usrsctp_deregister_address(this);
	Instances->erase(this);
}

void SctpTransport::onBufferedAmount(amount_callback callback) {
	mBufferedAmountCallback = std::move(callback);
}

void SctpTransport::start() {
	registerIncoming();
	connect();
}

void SctpTransport::stop() { close(); }

struct sockaddr_conn SctpTransport::getSockAddrConn(uint16_t port) {
	struct sockaddr_conn sconn = {};
	sconn.sconn_family = AF_CONN;
	sconn.sconn_port = htons(port);
	sconn.sconn_addr = this;
#ifdef HAVE_SCONN_LEN
	sconn.sconn_len = sizeof(sconn);
#endif
	return sconn;
}

void SctpTransport::connect() {
	PLOG_DEBUG << "SCTP connecting (local port=" << mPorts.local
	           << ", remote port=" << mPorts.remote << ")";
	changeState(State::Connecting);

	auto local = getSockAddrConn(mPorts.local);
	if (usrsctp_bind(mSock, reinterpret_cast<struct sockaddr *>(&local), sizeof(local)))
		throw std::runtime_error("Could not bind usrsctp socket, errno=" + std::to_string(errno));

	// According to RFC 8841, both endpoints must initiate the SCTP association, in a
	// simultaneous-open manner, irrelevent to the SDP setup role.
	// See https://www.rfc-editor.org/rfc/rfc8841.html#section-9.3
	auto remote = getSockAddrConn(mPorts.remote);
	int ret = usrsctp_connect(mSock, reinterpret_cast<struct sockaddr *>(&remote), sizeof(remote));
	if (ret && errno != EINPROGRESS)
		throw std::runtime_error("Connection attempt failed, errno=" + std::to_string(errno));
}

bool SctpTransport::send(message_ptr message) {
	TimedSendLock lock(mSendMutex, "send", mSendMutexOwner, mSendMutexDepth, mSendMutexAcquiredNs, mSendMutexOperation);
	if (state() != State::Connected)
		return false;

	if (!message)
		return trySendQueue();

	PLOG_VERBOSE << "Send size=" << message->size();

	if (message->size() > mMaxMessageSize)
		throw std::invalid_argument("Message is too large");

	// Flush the queue, and if nothing is pending, try to send directly
	if (trySendQueue() && trySendMessage(message))
		return true;

	const uint16_t streamId = to_uint16(message->stream);
	const ptrdiff_t size = ptrdiff_t(message_size_func(message));
	mSendQueue.push(std::move(message));
	updateBufferedAmount(streamId, size);
	return false;
}

bool SctpTransport::flush() {
	try {
		TimedSendLock lock(mSendMutex, "flush", mSendMutexOwner, mSendMutexDepth, mSendMutexAcquiredNs, mSendMutexOperation);
		if (state() != State::Connected)
			return false;

		trySendQueue();
		return true;

	} catch (const std::exception &e) {
		PLOG_WARNING << "SCTP flush: " << e.what();
		return false;
	}
}

void SctpTransport::closeStream(unsigned int stream) {
	TimedSendLock lock(mSendMutex, "closeStream", mSendMutexOwner, mSendMutexDepth, mSendMutexAcquiredNs, mSendMutexOperation);

	// RFC 8831 6.7. Closing a Data Channel
	// Closing of a data channel MUST be signaled by resetting the corresponding outgoing streams
	// See https://www.rfc-editor.org/rfc/rfc8831.html#section-6.7
	mSendQueue.push(make_message(0, Message::Reset, to_uint16(stream)));

	// This method must not call the buffered callback synchronously
	mProcessor.enqueue(&SctpTransport::flush, shared_from_this());
}

void SctpTransport::close() {
	mSendQueue.stop();
	if (state() == State::Connected) {
		mProcessor.enqueue(&SctpTransport::flush, shared_from_this());
	} else if (state() == State::Connecting) {
		PLOG_DEBUG << "SCTP early shutdown";
		if (usrsctp_shutdown(mSock, SHUT_RDWR)) {
			if (errno == ENOTCONN) {
				PLOG_VERBOSE << "SCTP already shut down";
			} else {
				PLOG_WARNING << "SCTP shutdown failed, errno=" << errno;
			}
		}
		changeState(State::Failed);
		mWrittenCondition.notify_all();
	}
}

unsigned int SctpTransport::maxStream() const {
	unsigned int streamsCount = mNegotiatedStreamsCount.value_or(MAX_SCTP_STREAMS_COUNT);
	return streamsCount > 0 ? streamsCount - 1 : 0;
}

void SctpTransport::incoming(message_ptr message) {
	// There could be a race condition here where we receive the remote INIT before the local one is
	// sent, which would result in the connection being aborted. Therefore, we need to wait for data
	// to be sent on our side (i.e. the local INIT) before proceeding.
	if (!mWrittenOnce) { // test the atomic boolean is not set first to prevent a lock contention
		std::unique_lock lock(mWriteMutex);
		mWrittenCondition.wait(lock, [&]() { return mWrittenOnce || state() == State::Failed; });
	}

	if (state() == State::Failed)
		return;

	if (!message) {
		PLOG_INFO << "SCTP disconnected";
		changeState(State::Disconnected);
		recv(nullptr);
		return;
	}

	PLOG_VERBOSE << "Incoming size=" << message->size();

	usrsctp_conninput(this, message->data(), message->size(), 0);
}

bool SctpTransport::outgoing(message_ptr message) {
	// Set recommended medium-priority DSCP value
	// See https://www.rfc-editor.org/rfc/rfc8837.html#section-5
	message->dscp = 10; // AF11: Assured Forwarding class 1, low drop probability
	return Transport::outgoing(std::move(message));
}

void SctpTransport::doRecv() {
	std::lock_guard lock(mRecvMutex);
	--mPendingRecvCount;
	try {
		while (state() != State::Disconnected && state() != State::Failed) {
			const size_t bufferSize = 65536;
			byte buffer[bufferSize];
			socklen_t fromlen = 0;
			struct sctp_rcvinfo info = {};
			socklen_t infolen = sizeof(info);
			unsigned int infotype = 0;
			int flags = 0;
			ssize_t len = usrsctp_recvv(mSock, buffer, bufferSize, nullptr, &fromlen, &info,
			                            &infolen, &infotype, &flags);
			if (len < 0) {
				if (errno == EWOULDBLOCK || errno == EAGAIN || errno == ECONNRESET)
					break;
				else
					throw std::runtime_error("SCTP recv failed, errno=" + std::to_string(errno));
			} else if (len == 0) {
				break;
			}

			PLOG_VERBOSE << "SCTP recv, len=" << len;

			// SCTP_FRAGMENT_INTERLEAVE does not seem to work as expected for messages > 64KB,
			// therefore partial notifications and messages need to be handled separately.
			if (flags & MSG_NOTIFICATION) {
				// SCTP event notification
				mPartialNotification.insert(mPartialNotification.end(), buffer, buffer + len);

				if (flags & MSG_EOR) {
					// Notification is complete, process it
					binary notification;
					mPartialNotification.swap(notification);
					auto n = reinterpret_cast<union sctp_notification *>(notification.data());
					processNotification(n, notification.size());
				}

			} else {
				// SCTP message
				mPartialMessage.insert(mPartialMessage.end(), buffer, buffer + len);
				if (mPartialMessage.size() > mMaxMessageSize) {
					PLOG_WARNING << "SCTP message is too large, truncating it";
					mPartialMessage.resize(mMaxMessageSize);
				}

				if (flags & MSG_EOR) {
					// Message is complete, process it
					binary message;
					mPartialMessage.swap(message);
					if (infotype != SCTP_RECVV_RCVINFO)
						throw std::runtime_error("Missing SCTP recv info");

					processData(std::move(message), info.rcv_sid, PayloadId(ntohl(info.rcv_ppid)));
				}
			}
		}
	} catch (const std::exception &e) {
		PLOG_WARNING << e.what();
	}
}

void SctpTransport::doFlush() {
	TimedSendLock lock(mSendMutex, "doFlush", mSendMutexOwner, mSendMutexDepth, mSendMutexAcquiredNs, mSendMutexOperation);
	--mPendingFlushCount;
	try {
		trySendQueue();
	} catch (const std::exception &e) {
		PLOG_WARNING << e.what();
	}
}

void SctpTransport::enqueueRecv() {
	if (mPendingRecvCount > 0)
		return;

	if (auto shared_this = weak_from_this().lock()) {
		// This is called from the upcall callback, we must not release the shared ptr here
		++mPendingRecvCount;
		mProcessor.enqueue(&SctpTransport::doRecv, std::move(shared_this));
	}
}

void SctpTransport::enqueueFlush() {
	if (mPendingFlushCount > 0)
		return;

	if (auto shared_this = weak_from_this().lock()) {
		// This is called from the upcall callback, we must not release the shared ptr here
		++mPendingFlushCount;
		mProcessor.enqueue(&SctpTransport::doFlush, std::move(shared_this));
	}
}

bool SctpTransport::trySendQueue() {
	// Requires mSendMutex to be locked
	while (auto next = mSendQueue.peek()) {
		message_ptr message = std::move(*next);
		if (!trySendMessage(message))
			return false;

		mSendQueue.pop();
		updateBufferedAmount(to_uint16(message->stream), -ptrdiff_t(message_size_func(message)));
	}

	if (!mSendQueue.running() && !std::exchange(mSendShutdown, true)) {
		PLOG_DEBUG << "SCTP shutdown";
		if (usrsctp_shutdown(mSock, SHUT_WR)) {
			if (errno == ENOTCONN) {
				PLOG_VERBOSE << "SCTP already shut down";
			} else {
				PLOG_WARNING << "SCTP shutdown failed, errno=" << errno;
				changeState(State::Disconnected);
				recv(nullptr);
			}
		}
	}

	return true;
}

bool SctpTransport::trySendMessage(const message_ptr &message) {
	// Requires mSendMutex to be locked
	if (state() != State::Connected)
		return false;

	uint32_t ppid;
	switch (message->type) {
	case Message::String:
		ppid = !message->empty() ? PPID_STRING : PPID_STRING_EMPTY;
		break;
	case Message::Binary:
		ppid = !message->empty() ? PPID_BINARY : PPID_BINARY_EMPTY;
		break;
	case Message::Control:
		ppid = PPID_CONTROL;
		break;
	case Message::Reset:
		sendReset(uint16_t(message->stream));
		return true;
	default:
		// Ignore
		return true;
	}

	PLOG_VERBOSE << "SCTP try send size=" << message->size();

	// TODO: Implement SCTP ndata specification draft when supported everywhere
	// See https://datatracker.ietf.org/doc/html/draft-ietf-tsvwg-sctp-ndata-08

	const Reliability reliability = message->reliability ? *message->reliability : Reliability();

	struct sctp_sendv_spa spa = {};

	// set sndinfo
	spa.sendv_flags |= SCTP_SEND_SNDINFO_VALID;
	spa.sendv_sndinfo.snd_sid = uint16_t(message->stream);
	spa.sendv_sndinfo.snd_ppid = htonl(ppid);
	spa.sendv_sndinfo.snd_flags |= SCTP_EOR; // implicit here

	// set prinfo
	spa.sendv_flags |= SCTP_SEND_PRINFO_VALID;
	if (reliability.unordered)
		spa.sendv_sndinfo.snd_flags |= SCTP_UNORDERED;

	if (reliability.maxPacketLifeTime) {
		spa.sendv_flags |= SCTP_SEND_PRINFO_VALID;
		spa.sendv_prinfo.pr_policy = SCTP_PR_SCTP_TTL;
		spa.sendv_prinfo.pr_value = to_uint32(reliability.maxPacketLifeTime->count());
	} else if (reliability.maxRetransmits) {
		spa.sendv_flags |= SCTP_SEND_PRINFO_VALID;
		spa.sendv_prinfo.pr_policy = SCTP_PR_SCTP_RTX;
		spa.sendv_prinfo.pr_value = to_uint32(*reliability.maxRetransmits);
	}
	// else {
	// 	spa.sendv_prinfo.pr_policy = SCTP_PR_SCTP_NONE;
	// }
	// Deprecated
	else switch (reliability.typeDeprecated) {
	case Reliability::Type::Rexmit:
		spa.sendv_flags |= SCTP_SEND_PRINFO_VALID;
		spa.sendv_prinfo.pr_policy = SCTP_PR_SCTP_RTX;
		spa.sendv_prinfo.pr_value = to_uint32(std::get<int>(reliability.rexmit));
		break;
	case Reliability::Type::Timed:
		spa.sendv_flags |= SCTP_SEND_PRINFO_VALID;
		spa.sendv_prinfo.pr_policy = SCTP_PR_SCTP_TTL;
		spa.sendv_prinfo.pr_value = to_uint32(std::get<milliseconds>(reliability.rexmit).count());
		break;
	default:
		spa.sendv_prinfo.pr_policy = SCTP_PR_SCTP_NONE;
		break;
	}

	ssize_t ret;
	const auto sendStart = steady_clock::now();
	if (!message->empty()) {
		ret = usrsctp_sendv(mSock, message->data(), message->size(), nullptr, 0, &spa, sizeof(spa),
		                    SCTP_SENDV_SPA, 0);
	} else {
		const char zero = 0;
		ret = usrsctp_sendv(mSock, &zero, 1, nullptr, 0, &spa, sizeof(spa), SCTP_SENDV_SPA, 0);
	}
	const auto sendDuration = duration_cast<microseconds>(steady_clock::now() - sendStart).count();
	if (sendDuration >= 1000) {
		PLOG_WARNING << "SCTP usrsctp_sendv duration_us=" << sendDuration
		             << ", stream=" << message->stream << ", size=" << message->size()
		             << ", thread=" << std::this_thread::get_id();
	}

	if (ret < 0) {
		if (errno == EWOULDBLOCK || errno == EAGAIN) {
			PLOG_VERBOSE << "SCTP sending not possible";
			return false;
		}

		PLOG_ERROR << "SCTP sending failed, errno=" << errno;
		throw std::runtime_error("Sending failed, errno=" + std::to_string(errno));
	}

	PLOG_VERBOSE << "SCTP sent size=" << message->size();
	if (message->type == Message::Binary || message->type == Message::String)
		mBytesSent += message->size();
	return true;
}

void SctpTransport::updateBufferedAmount(uint16_t streamId, ptrdiff_t delta) {
	// Requires mSendMutex to be locked

	if (delta == 0)
		return;

	auto it = mBufferedAmount.insert(std::make_pair(streamId, 0)).first;
	size_t amount = size_t(std::max(ptrdiff_t(it->second) + delta, ptrdiff_t(0)));
	if (amount == 0)
		mBufferedAmount.erase(it);
	else
		it->second = amount;

	// Synchronously call the buffered amount callback
	triggerBufferedAmount(streamId, amount);
}

void SctpTransport::triggerBufferedAmount(uint16_t streamId, size_t amount) {
#ifdef RTC_ENABLE_INTERNAL_TESTS
	PLOG_WARNING << "SCTP buffered callback begin, stream=" << streamId
	             << ", amount=" << amount << ", thread=" << std::this_thread::get_id();
#endif
	try {
		mBufferedAmountCallback(streamId, amount);
	} catch (const std::exception &e) {
		PLOG_WARNING << "SCTP buffered amount callback: " << e.what();
	}
#ifdef RTC_ENABLE_INTERNAL_TESTS
	PLOG_WARNING << "SCTP buffered callback end, stream=" << streamId
	             << ", thread=" << std::this_thread::get_id();
#endif
}

void SctpTransport::sendReset(uint16_t streamId) {
	// Requires mSendMutex to be locked
	if (state() != State::Connected)
		return;

	PLOG_DEBUG << "SCTP resetting stream " << streamId;

	using srs_t = struct sctp_reset_streams;
	const size_t len = sizeof(srs_t) + sizeof(uint16_t);
	alignas(alignof(srs_t)) byte buffer[len] = {};
	srs_t &srs = *reinterpret_cast<srs_t *>(buffer);
	srs.srs_flags = SCTP_STREAM_RESET_OUTGOING;
	srs.srs_number_streams = 1;
	srs.srs_stream_list[0] = streamId;

	mResetInProgress = true;
	scope_guard resetFlag([this] { mResetInProgress = false; });
	const auto resetStart = steady_clock::now();
	PLOG_WARNING << "SCTP sendReset started, stream=" << streamId;
	const int resetResult = usrsctp_setsockopt(mSock, IPPROTO_SCTP, SCTP_RESET_STREAMS, &srs, len);
	const int resetError = errno;
	const auto resetDuration = duration_cast<microseconds>(steady_clock::now() - resetStart).count();
	PLOG_WARNING << "SCTP sendReset finished, stream=" << streamId
	             << ", duration_us=" << resetDuration << ", thread=" << std::this_thread::get_id();
	if (resetResult) {
		if (resetError == EINVAL) {
			PLOG_DEBUG << "SCTP stream " << streamId << " already reset";
		} else {
			PLOG_WARNING << "SCTP reset stream " << streamId << " failed, errno=" << resetError;
		}
	}
}

void SctpTransport::handleUpcall() noexcept {
	try {
		PLOG_VERBOSE << "Handle upcall";

		int events = usrsctp_get_events(mSock);

		if (events & SCTP_EVENT_READ)
			enqueueRecv();

		if (events & SCTP_EVENT_WRITE)
			enqueueFlush();

	} catch (const std::exception &e) {
		PLOG_ERROR << "SCTP upcall: " << e.what();
	}
}

int SctpTransport::handleWrite(byte *data, size_t len, uint8_t /*tos*/,
                                uint8_t /*set_df*/) noexcept {
	const bool resetOutput = mResetInProgress.load();
	const auto outputStart = steady_clock::now();
	if (resetOutput) {
		PLOG_WARNING << "SCTP reset output callback started, size=" << len;
	}
	try {
		std::unique_lock lock(mWriteMutex, std::defer_lock);
		const auto lockStart = steady_clock::now();
		if (!lock.try_lock()) {
			lock.lock();
		}
		const auto lockWait = duration_cast<microseconds>(steady_clock::now() - lockStart).count();
		if (lockWait >= 1000) {
			PLOG_WARNING << "SCTP output callback write mutex wait_us=" << lockWait
			             << ", thread=" << std::this_thread::get_id();
		}
		PLOG_VERBOSE << "Handle write, len=" << len;

		const auto outgoingStart = steady_clock::now();
		if (!outgoing(make_message(data, data + len))) {
			const auto outgoingDuration = duration_cast<microseconds>(steady_clock::now() - outgoingStart).count();
			if (outgoingDuration >= 1000) {
				PLOG_WARNING << "SCTP output callback lower-layer duration_us=" << outgoingDuration
				             << ", size=" << len << ", thread=" << std::this_thread::get_id();
			}
			if (resetOutput) {
				PLOG_WARNING << "SCTP reset output callback rejected";
			}
			return -1;
		}
		const auto outgoingDuration = duration_cast<microseconds>(steady_clock::now() - outgoingStart).count();
		if (outgoingDuration >= 1000) {
			PLOG_WARNING << "SCTP output callback lower-layer duration_us=" << outgoingDuration
			             << ", size=" << len << ", thread=" << std::this_thread::get_id();
		}

		mWritten = true;
		mWrittenOnce = true;
		mWrittenCondition.notify_all();

	} catch (const std::exception &e) {
		PLOG_ERROR << "SCTP write: " << e.what();
		if (resetOutput) {
			PLOG_WARNING << "SCTP reset output callback failed: " << e.what();
		}
		return -1;
	}
	if (resetOutput) {
		PLOG_WARNING << "SCTP reset output callback finished, duration_ms="
		             << duration_cast<milliseconds>(steady_clock::now() - outputStart).count();
	}
	return 0; // success
}
void SctpTransport::processData(binary &&data, uint16_t sid, PayloadId ppid) {
	PLOG_VERBOSE << "Process data, size=" << data.size();

	// RFC 8831: The usage of the PPIDs "WebRTC String Partial" and "WebRTC Binary Partial" is
	// deprecated. They were used for a PPID-based fragmentation and reassembly of user messages
	// belonging to reliable and ordered data channels.
	// See https://www.rfc-editor.org/rfc/rfc8831.html#section-6.6
	// We handle those PPIDs at reception for compatibility reasons but shall never send them.
	switch (ppid) {
	case PPID_CONTROL:
		recv(make_message(std::move(data), Message::Control, sid));
		break;

	case PPID_STRING_PARTIAL: // deprecated
		mPartialStringData.insert(mPartialStringData.end(), data.begin(), data.end());
		mPartialStringData.resize(mMaxMessageSize);
		break;

	case PPID_STRING:
		if (mPartialStringData.empty()) {
			mBytesReceived += data.size();
			recv(make_message(std::move(data), Message::String, sid));
		} else {
			mPartialStringData.insert(mPartialStringData.end(), data.begin(), data.end());
			mPartialStringData.resize(mMaxMessageSize);
			mBytesReceived += mPartialStringData.size();
			auto message = make_message(std::move(mPartialStringData), Message::String, sid);
			mPartialStringData.clear();
			recv(std::move(message));
		}
		break;

	case PPID_STRING_EMPTY:
		recv(make_message(std::move(mPartialStringData), Message::String, sid));
		mPartialStringData.clear();
		break;

	case PPID_BINARY_PARTIAL: // deprecated
		mPartialBinaryData.insert(mPartialBinaryData.end(), data.begin(), data.end());
		mPartialBinaryData.resize(mMaxMessageSize);
		break;

	case PPID_BINARY:
		if (mPartialBinaryData.empty()) {
			mBytesReceived += data.size();
			recv(make_message(std::move(data), Message::Binary, sid));
		} else {
			mPartialBinaryData.insert(mPartialBinaryData.end(), data.begin(), data.end());
			mPartialBinaryData.resize(mMaxMessageSize);
			mBytesReceived += mPartialBinaryData.size();
			auto message = make_message(std::move(mPartialBinaryData), Message::Binary, sid);
			mPartialBinaryData.clear();
			recv(std::move(message));
		}
		break;

	case PPID_BINARY_EMPTY:
		recv(make_message(std::move(mPartialBinaryData), Message::Binary, sid));
		mPartialBinaryData.clear();
		break;

	default:
		// Unknown
		COUNTER_UNKNOWN_PPID++;
		PLOG_VERBOSE << "Unknown PPID: " << uint32_t(ppid);
		return;
	}
}

void SctpTransport::processNotification(const union sctp_notification *notify, size_t len) {
	if (len != size_t(notify->sn_header.sn_length)) {
		PLOG_WARNING << "Unexpected notification length, expected=" << notify->sn_header.sn_length
		             << ", actual=" << len;
		return;
	}

	auto type = notify->sn_header.sn_type;
	PLOG_VERBOSE << "Processing notification, type=" << type;

	switch (type) {
	case SCTP_ASSOC_CHANGE: {
		PLOG_VERBOSE << "SCTP association change event";
		const struct sctp_assoc_change &sac = notify->sn_assoc_change;
		if (sac.sac_state == SCTP_COMM_UP) {
			PLOG_DEBUG << "SCTP negotiated streams: incoming=" << sac.sac_inbound_streams
			           << ", outgoing=" << sac.sac_outbound_streams;
			mNegotiatedStreamsCount.emplace(
			    std::min(sac.sac_inbound_streams, sac.sac_outbound_streams));

			PLOG_INFO << "SCTP connected";
			changeState(State::Connected);
		} else {
			if (state() == State::Connected) {
				PLOG_INFO << "SCTP disconnected";
				changeState(State::Disconnected);
				recv(nullptr);
			} else {
				PLOG_ERROR << "SCTP connection failed";
				changeState(State::Failed);
			}
			mWrittenCondition.notify_all();
		}
		break;
	}

	case SCTP_SENDER_DRY_EVENT: {
		PLOG_VERBOSE << "SCTP sender dry event";
		// It should not be necessary since the send callback should have been called already,
		// but to be sure, let's try to send now.
		flush();
		break;
	}

	case SCTP_STREAM_RESET_EVENT: {
		const struct sctp_stream_reset_event &reset_event = notify->sn_strreset_event;
		const int count = (reset_event.strreset_length - sizeof(reset_event)) / sizeof(uint16_t);
		const uint16_t flags = reset_event.strreset_flags;

		IF_PLOG(plog::verbose) {
			std::ostringstream desc;
			desc.imbue(std::locale::classic());
			desc << "flags=";
			if (flags & SCTP_STREAM_RESET_OUTGOING_SSN && flags & SCTP_STREAM_RESET_INCOMING_SSN)
				desc << "outgoing|incoming";
			else if (flags & SCTP_STREAM_RESET_OUTGOING_SSN)
				desc << "outgoing";
			else if (flags & SCTP_STREAM_RESET_INCOMING_SSN)
				desc << "incoming";
			else
				desc << "0";

			desc << ", streams=[";
			for (int i = 0; i < count; ++i) {
				uint16_t streamId = reset_event.strreset_stream_list[i];
				desc << (i != 0 ? "," : "") << streamId;
			}
			desc << "]";

			PLOG_VERBOSE << "SCTP reset event, " << desc.str();
		}

		// RFC 8831 6.7. Closing a Data Channel
		// If one side decides to close the data channel, it resets the corresponding outgoing
		// stream. When the peer sees that an incoming stream was reset, it also resets its
		// corresponding outgoing stream.
		// See https://www.rfc-editor.org/rfc/rfc8831.html#section-6.7
		if (flags & SCTP_STREAM_RESET_INCOMING_SSN) {
			for (int i = 0; i < count; ++i) {
				uint16_t streamId = reset_event.strreset_stream_list[i];
				recv(make_message(0, Message::Reset, streamId));
			}
		}
		break;
	}

	default:
		// Ignore
		break;
	}
}

void SctpTransport::clearStats() {
	mBytesReceived = 0;
	mBytesSent = 0;
}

size_t SctpTransport::bytesSent() { return mBytesSent; }

size_t SctpTransport::bytesReceived() { return mBytesReceived; }

optional<milliseconds> SctpTransport::rtt() {
	if (state() != State::Connected)
		return nullopt;

	struct sctp_status status = {};
	socklen_t len = sizeof(status);
	if (usrsctp_getsockopt(mSock, IPPROTO_SCTP, SCTP_STATUS, &status, &len))
		return nullopt;

	return milliseconds(status.sstat_primary.spinfo_srtt);
}

void SctpTransport::UpcallCallback(struct socket *, void *arg, int /* flags */) {
	auto *transport = static_cast<SctpTransport *>(arg);

	if (auto locked = Instances->lock(transport))
		transport->handleUpcall();
}

int SctpTransport::WriteCallback(void *ptr, void *data, size_t len, uint8_t tos, uint8_t set_df) {
	auto *transport = static_cast<SctpTransport *>(ptr);

#ifndef SCTP_ACCEPT_ZERO_CHECKSUM
	// Set the CRC32 ourselves as we have enabled CRC32 offloading
	if (len >= 12) {
		uint32_t *checksum = reinterpret_cast<uint32_t *>(data) + 2;
		*checksum = 0;
		*checksum = usrsctp_crc32c(data, len);
	}
#endif

	// Workaround for sctplab/usrsctp#405: Send callback is invoked on already closed socket
	// https://github.com/sctplab/usrsctp/issues/405
	if (auto locked = Instances->lock(transport))
		return transport->handleWrite(static_cast<byte *>(data), len, tos, set_df);
	else
		return -1;
}

void SctpTransport::DebugCallback(const char *format, ...) {
	const size_t bufferSize = 1024;
	char buffer[bufferSize];
	va_list va;
	va_start(va, format);
	int len = std::vsnprintf(buffer, bufferSize, format, va);
	va_end(va);
	if (len <= 0)
		return;

	len = std::min(len, int(bufferSize - 1));
	buffer[len - 1] = '\0'; // remove newline

	PLOG_VERBOSE << "usrsctp: " << buffer; // usrsctp debug as verbose
}


#ifdef RTC_ENABLE_INTERNAL_TESTS
namespace {

class BlockingSctpLowerTransport final : public Transport {
public:
	BlockingSctpLowerTransport() : mDeliveryThread([this] { deliveryLoop(); }) {}

	~BlockingSctpLowerTransport() override {
		{
			std::lock_guard lock(mDeliveryMutex);
			mStopping = true;
		}
		mDeliveryCondition.notify_all();
		if (mDeliveryThread.joinable())
			mDeliveryThread.join();
	}

	void setPeer(const std::shared_ptr<BlockingSctpLowerTransport> &peer) { mPeer = peer; }

	void block() {
		std::lock_guard lock(mGateMutex);
		mBlocked = true;
		mEntered = false;
	}

	bool waitUntilEntered(std::chrono::milliseconds timeout) {
		std::unique_lock lock(mGateMutex);
		return mGateCondition.wait_for(lock, timeout, [&] { return mEntered; });
	}

	void release() {
		{
			std::lock_guard lock(mGateMutex);
			mBlocked = false;
		}
		mGateCondition.notify_all();
	}

	bool send(message_ptr message) override {
		{
			std::unique_lock lock(mGateMutex);
			if (mBlocked) {
				PLOG_WARNING << "SCTP controlled lower send blocked, lower=" << this
				             << ", thread=" << std::this_thread::get_id();
				mEntered = true;
				mGateCondition.notify_all();
				mGateCondition.wait(lock, [&] { return !mBlocked; });
				PLOG_WARNING << "SCTP controlled lower send released, lower=" << this
				             << ", thread=" << std::this_thread::get_id();
			}
		}

		if (auto peer = mPeer.lock())
			peer->enqueue(std::move(message));
		return true;
	}

private:
	void enqueue(message_ptr message) {
		{
			std::lock_guard lock(mDeliveryMutex);
			mIncoming.push_back(std::move(message));
		}
		mDeliveryCondition.notify_one();
	}

	void deliveryLoop() {
		for (;;) {
			message_ptr message;
			{
				std::unique_lock lock(mDeliveryMutex);
				mDeliveryCondition.wait(lock, [&] { return mStopping || !mIncoming.empty(); });
				if (mStopping && mIncoming.empty())
					return;
				message = std::move(mIncoming.front());
				mIncoming.pop_front();
			}
			recv(std::move(message));
		}
	}

	std::weak_ptr<BlockingSctpLowerTransport> mPeer;
	std::mutex mGateMutex;
	std::condition_variable mGateCondition;
	bool mBlocked = false;
	bool mEntered = false;
	std::mutex mDeliveryMutex;
	std::condition_variable mDeliveryCondition;
	std::deque<message_ptr> mIncoming;
	bool mStopping = false;
	std::thread mDeliveryThread;
};

} // namespace

bool runSctpLowerTransportStarvationTest(std::string &failure) {
	rtc::Cleanup().wait();
	rtc::SetThreadPoolSize(16);
	rtc::Preload();

	constexpr int workerCount = 16;
	struct Pair {
		std::shared_ptr<BlockingSctpLowerTransport> lowerA;
		std::shared_ptr<BlockingSctpLowerTransport> lowerB;
		std::shared_ptr<SctpTransport> a;
		std::shared_ptr<SctpTransport> b;
	};

	std::vector<Pair> pairs;
	std::atomic<int> connected = 0;
	std::mutex connectedMutex;
	std::condition_variable connectedCondition;
	std::vector<std::future<void>> sends;
	std::vector<std::thread> contenders;
	std::atomic<int> contenderStarted = 0;
	std::atomic<int> contenderCompleted = 0;
	std::shared_future<std::shared_ptr<Certificate>> certificateFuture;
	std::atomic<bool> testFinished = false;
	std::mutex watchdogMutex;
	std::condition_variable watchdogCondition;
	std::atomic<const char *> phase{"create-associations"};
	std::thread watchdog([&] {
		std::unique_lock lock(watchdogMutex);
		if (!watchdogCondition.wait_for(lock, std::chrono::seconds(90), [&] {
			    return testFinished.load();
		    })) {
			PLOG_ERROR << "SCTP lower-transport starvation test exceeded 90-second watchdog"
			          << ", phase=" << phase.load() << ", connected=" << connected.load();
			std::_Exit(EXIT_FAILURE);
		}
	});
	std::chrono::steady_clock::time_point certificateQueuedAt;
	bool sendsCompleted = true;
	bool certificateCompleted = true;
	ThreadPoolStats blockedStats{0, 0, 0};

	auto releaseAndJoin = [&] {
		phase.store("release-lower-transports-and-join-sends");
		PLOG_WARNING << "SCTP starvation cleanup: releasing lower transports, sends=" << sends.size();
		for (auto &pair : pairs) {
			pair.lowerA->release();
			pair.lowerB->release();
		}
		for (auto &send : sends)
			if (send.valid())
				send.wait();
		PLOG_WARNING << "SCTP starvation cleanup: send futures joined";
		for (auto &thread : contenders)
			if (thread.joinable())
				thread.join();
	};

	try {
		Configuration config;
		for (int i = 0; i < workerCount; ++i) {
			auto lowerA = std::make_shared<BlockingSctpLowerTransport>();
			auto lowerB = std::make_shared<BlockingSctpLowerTransport>();
			lowerA->setPeer(lowerB);
			lowerB->setPeer(lowerA);

			auto onState = [&](Transport::State state) {
				if (state == Transport::State::Connected) {
					{
						std::lock_guard lock(connectedMutex);
						connected.fetch_add(1);
						connectedCondition.notify_all();
					}
				}
			};

			Pair pair;
			pair.lowerA = lowerA;
			pair.lowerB = lowerB;
			pair.a = std::make_shared<SctpTransport>(
			    lowerA, config, SctpTransport::Ports{}, nullptr, nullptr, onState);
			pair.b = std::make_shared<SctpTransport>(
			    lowerB, config, SctpTransport::Ports{}, nullptr, nullptr, onState);
			pairs.push_back(std::move(pair));
		}

		for (auto &pair : pairs) {
			pair.a->start();
			pair.b->start();
		}

		{
			phase.store("wait-for-associations");
			std::unique_lock lock(connectedMutex);
			if (!connectedCondition.wait_for(lock, std::chrono::seconds(20), [&] {
				    return connected.load() == workerCount * 2;
			    }))
				failure = "Timed out establishing all controlled SCTP associations";
		}

		if (failure.empty()) {
			phase.store("block-lower-transports");
			for (auto &pair : pairs)
				pair.lowerA->block();

			phase.store("enqueue-controlled-sends");
			for (auto &pair : pairs) {
				auto transport = pair.a;
				sends.push_back(enqueueThreadPoolTaskForTesting([transport] {
					if (!transport->send(rtc::make_message(1, rtc::Message::Binary, 0)))
						throw std::runtime_error("Controlled SCTP send was not accepted");
				}));
			}

			phase.store("wait-for-lower-send-entry");
			for (auto &pair : pairs) {
				if (!pair.lowerA->waitUntilEntered(std::chrono::seconds(10))) {
					failure = "A controlled SCTP send did not reach the blocked lower transport";
					break;
				}
			}
		}

		auto stats = getThreadPoolStats();
		if (failure.empty() &&
		    (stats.workerCount != workerCount || stats.busyWorkerCount != workerCount))
			failure = "Blocked SCTP sends did not occupy all 16 thread-pool workers";

		if (failure.empty()) {
			phase.store("queue-certificate-task");
			certificateQueuedAt = std::chrono::steady_clock::now();
			certificateFuture = makeCertificateForTesting();
			stats = getThreadPoolStats();
			if (stats.busyWorkerCount != workerCount || stats.queuedTaskCount < 1 ||
			    certificateFuture.wait_for(std::chrono::milliseconds(0)) != std::future_status::timeout)
				failure = "Certificate task was not queued behind the blocked SCTP sends";
		}

		if (failure.empty()) {
			phase.store("start-lock-contenders");
			for (auto &pair : pairs) {
				auto transport = pair.a;
				contenders.emplace_back([transport, &contenderStarted, &contenderCompleted] {
					contenderStarted.fetch_add(1);
					transport->flush();
					contenderCompleted.fetch_add(1);
				});
			}

			const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
			while (contenderStarted.load() != workerCount &&
			       std::chrono::steady_clock::now() < deadline)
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
			phase.store("close-sctp-transports");
			for (auto &pair : pairs)
				pair.a->close();
			stats = getThreadPoolStats();
			if (stats.queuedTaskCount < 1)
				failure = "SCTP close work was not queued while the workers were blocked";
		}

		blockedStats = getThreadPoolStats();
	} catch (const std::exception &e) {
		failure = e.what();
	}

	releaseAndJoin();

	phase.store("wait-for-send-futures");
	for (auto &send : sends) {
		if (send.valid()) {
			if (send.wait_for(std::chrono::seconds(10)) != std::future_status::ready)
				sendsCompleted = false;
			try {
				send.get();
			} catch (const std::exception &e) {
				if (failure.empty())
					failure = e.what();
			}
		}
	}

	certificateCompleted = !certificateFuture.valid() ||
	    certificateFuture.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	phase.store("wait-for-certificate");
	if (certificateFuture.valid() && certificateCompleted) {
		try {
			certificateFuture.get();
		} catch (const std::exception &e) {
			if (failure.empty())
				failure = e.what();
		}
	}

	if (!sendsCompleted && failure.empty())
		failure = "Blocked SCTP sends did not drain after releasing the lower transports";
	if (contenderCompleted.load() != contenderStarted.load() && failure.empty())
		failure = "SCTP flush contenders did not complete after releasing the send mutex";
	if (!certificateCompleted && failure.empty())
		failure = "Certificate task did not complete after an SCTP worker was released";

	const auto certificateDelayUs = certificateCompleted && certificateFuture.valid()
	    ? std::chrono::duration_cast<std::chrono::microseconds>(
	          std::chrono::steady_clock::now() - certificateQueuedAt).count()
	    : -1;
	std::clog << "SCTP lower-transport starvation reproduction: workers="
	          << blockedStats.workerCount << ", busy=" << blockedStats.busyWorkerCount
	          << ", queued=" << blockedStats.queuedTaskCount
	          << ", lock_contenders=" << contenderStarted.load()
	          << ", lock_contenders_completed=" << contenderCompleted.load()
	          << ", certificate_completed=" << certificateCompleted
	          << ", certificate_delay_us=" << certificateDelayUs << std::endl;

	phase.store("close-and-clear-pairs");
	for (auto &pair : pairs) {
		if (pair.a)
			pair.a->close();
		if (pair.b)
			pair.b->close();
	}
	pairs.clear();
	certificateFuture = {};
	phase.store("final-cleanup");
	rtc::Cleanup().wait();

	testFinished = true;
	watchdogCondition.notify_all();
	watchdog.join();
	return failure.empty();
}
#endif

} // namespace rtc::impl
