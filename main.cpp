// realtime-signalling-demo: two native peers set up a WebRTC data channel
// without a signalling server of their own. They meet on a Metered Realtime
// Messaging channel, exchange the SDP offer, the answer and ICE candidates
// over it, and receive their TURN credential from it as well. The data
// channel is then relayed by Metered TURN over TLS on port 443.
//
//   realtime-signalling-demo host
//       Creates a session, prints its code, and waits. Echoes back every
//       datagram it receives.
//
//   realtime-signalling-demo join --session <code>
//       Joins that session, sends datagrams and counts the echoes.
//
// Both the signalling WebSocket (RealtimeClient) and the TURN connection
// (TurnTlsTunnel) are made by libcurl, so both work through an HTTP proxy
// that requires authentication.
#include "RealtimeClient.h"
#include "TurnTlsTunnel.h"
#include "options.h"

#include <rtc/rtc.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <exception>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <thread>
#include <vector>

using json = nlohmann::json;

using Clock = std::chrono::steady_clock;

static const int kDatagrams = 10;

// State shared with libdatachannel callbacks. Declare it before the peer
// connections so that it is still alive while they shut down.
struct Session {
	std::mutex mutex;
	std::condition_variable changed;
	bool open = false;       // the joiner's channel is open
	bool failed = false;     // no relay candidate could be gathered
	bool peerClosed = false; // the host's channel was closed by the joiner
	int echoed = 0;          // echoes received by the joiner
	int echoedBack = 0;      // datagrams echoed by the host
	std::map<uint32_t, Clock::time_point> sentAt;
	std::shared_ptr<rtc::DataChannel> incoming;
};

static void printSelectedPair(const char *name, rtc::PeerConnection &pc) {
	rtc::Candidate local, remote;
	if (!pc.getSelectedCandidatePair(&local, &remote)) {
		std::cout << name << ": no selected candidate pair\n";
		return;
	}
	std::cout << name << " selected pair:\n  local:  " << std::string(local)
	          << "\n  remote: " << std::string(remote) << "\n";
}

// Points libdatachannel at the tunnel as a plain TURN-over-TCP server. This
// is the equivalent of the ICE server URL
//     turn:127.0.0.1:<port>?transport=tcp
// Do not set config.proxyServer: the tunnel does the proxying, and libnice
// would otherwise try to reach 127.0.0.1 through the proxy.
static rtc::Configuration relayOnlyConfig(const TurnTlsTunnel &tunnel, const std::string &username,
                                          const std::string &credential) {
	rtc::Configuration config;
	config.iceServers.emplace_back("127.0.0.1", tunnel.localPort(), username, credential,
	                               rtc::IceServer::RelayType::TurnTcp);
	config.iceTransportPolicy = rtc::TransportPolicy::Relay; // relay candidates only
	return config;
}

// Prints state changes, and reports the case where no relay candidate could
// be gathered. Returns the candidate counter for the caller's own callback.
static std::shared_ptr<std::atomic<int>> watch(const char *name, rtc::PeerConnection &pc,
                                               Session &session) {
	auto candidates = std::make_shared<std::atomic<int>>(0);
	pc.onStateChange([name](rtc::PeerConnection::State state) {
		std::cout << name << " state: " << state << "\n";
	});
	pc.onGatheringStateChange([&session, name,
	                           candidates](rtc::PeerConnection::GatheringState state) {
		if (state == rtc::PeerConnection::GatheringState::Complete && *candidates == 0) {
			std::cout << name << ": no relay candidate was gathered. Check the [tunnel] "
			             "lines above; if the TLS connection was established, check the "
			             "TURN username and credential.\n";
			std::lock_guard<std::mutex> lock(session.mutex);
			session.failed = true;
			session.changed.notify_all();
		}
	});
	return candidates;
}

// The host: sends every datagram it receives straight back.
static void echoIncoming(rtc::PeerConnection &pc, Session &session) {
	pc.onDataChannel([&session](std::shared_ptr<rtc::DataChannel> channel) {
		std::weak_ptr<rtc::DataChannel> weak = channel;
		channel->onMessage([&session, weak](rtc::message_variant message) {
			if (auto channel = weak.lock())
				channel->send(std::move(message));
			std::lock_guard<std::mutex> lock(session.mutex);
			++session.echoedBack;
		});
		channel->onClosed([&session] {
			std::lock_guard<std::mutex> lock(session.mutex);
			session.peerClosed = true;
			session.changed.notify_all();
		});
		std::lock_guard<std::mutex> lock(session.mutex);
		session.incoming = channel;
		session.changed.notify_all();
	});
}

// The joiner: an unreliable, unordered channel, which gives datagram
// semantics like UDP. Creating it starts the offer.
static std::shared_ptr<rtc::DataChannel> openSendingChannel(rtc::PeerConnection &pc,
                                                            Session &session) {
	rtc::DataChannelInit init;
	init.reliability.unordered = true;
	init.reliability.maxRetransmits = 0;
	auto channel = pc.createDataChannel("datagrams", init);
	channel->onOpen([&session] {
		std::lock_guard<std::mutex> lock(session.mutex);
		session.open = true;
		session.changed.notify_all();
	});
	channel->onMessage([&session](rtc::message_variant message) {
		const auto *data = std::get_if<rtc::binary>(&message);
		if (!data || data->size() < sizeof(uint32_t))
			return;
		uint32_t sequence;
		std::memcpy(&sequence, data->data(), sizeof(sequence));
		std::lock_guard<std::mutex> lock(session.mutex);
		const auto sent = session.sentAt.find(sequence);
		if (sent == session.sentAt.end())
			return;
		const auto rtt =
		    std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - sent->second);
		std::cout << "echo of datagram " << sequence << " (" << data->size() << " bytes) after "
		          << rtt.count() << " ms\n";
		++session.echoed;
		session.changed.notify_all();
	});
	return channel;
}

// Sends the datagrams on an open channel and reports how many came back.
static bool sendDatagrams(rtc::DataChannel &channel, Session &session) {
	for (uint32_t sequence = 0; sequence < static_cast<uint32_t>(kDatagrams); ++sequence) {
		rtc::binary datagram(200, std::byte{0});
		std::memcpy(datagram.data(), &sequence, sizeof(sequence));
		{
			std::lock_guard<std::mutex> lock(session.mutex);
			session.sentAt[sequence] = Clock::now();
		}
		channel.send(std::move(datagram));
		std::this_thread::sleep_for(std::chrono::milliseconds(100));
	}

	// The channel is unreliable, so a lost datagram is not retransmitted.
	std::unique_lock<std::mutex> lock(session.mutex);
	session.changed.wait_for(lock, std::chrono::seconds(5),
	                         [&] { return session.echoed == kDatagrams; });
	const bool ok = session.echoed > 0;
	std::cout << (ok ? "OK" : "FAIL") << ": " << session.echoed << "/" << kDatagrams
	          << " datagrams echoed through the relay\n";
	return ok;
}

// A session is a channel whose name only the invited peers know, so the code
// has to be long and random: 128 bits from the system's random source.
static std::string newSessionCode() {
	std::random_device random;
	static const char *hex = "0123456789abcdef";
	std::string code;
	for (int i = 0; i < 4; ++i)
		for (uint32_t word = random(), n = 0; n < 8; ++n, word >>= 4)
			code += hex[word & 15];
	return code;
}

// What a "closed" frame means for the user. Returns true when reconnecting
// cannot help.
static bool explainClosed(const json &frame, bool everConnected) {
	const int code = frame.value("code", 0);
	const int status = frame.value("status", 0);
	const int proxyStatus = frame.value("proxyStatus", 0);
	std::cout << "Signalling connection closed: " << frame.value("reason", "");
	if (code)
		std::cout << " (close code " << code << ")";
	std::cout << "\n";

	if (proxyStatus) {
		std::cout << "The proxy refused the connection (HTTP " << proxyStatus
		          << "). Check PROXY_USERNAME and PROXY_PASSWORD.\n";
		return true;
	}
	if (status == 401 || code == 4001) {
		std::cout << "Realtime Messaging rejected the key. Check REALTIME_KEY.\n";
		return true;
	}
	if (code == 4003 || code == 4012 || code == 4020) {
		std::cout << "Realtime Messaging closed the connection for this key or account; see "
		             "the close codes in the protocol documentation.\n";
		return true;
	}
	if (code == 4010) {
		std::cout << "The plan's limit of concurrent connections is reached.\n";
		return true;
	}
	if (!everConnected) {
		std::cout << "Could not connect to Realtime Messaging. Check the network and the proxy "
		             "settings.\n";
		return true;
	}
	return false;
}

// What to tell the user for an "error" frame. Returns true when retrying
// cannot help, because the key itself does not allow the request.
static bool explainError(const json &frame) {
	const std::string code = frame.value("code", "");
	const std::string request = frame.value("requestId", "");
	std::cout << "Realtime Messaging error: " << code << " " << frame.value("message", "")
	          << "\n";
	if (code == "action_not_permitted") {
		std::cout << (request.rfind("send", 0) == 0
		                  ? "The key is not allowed to send direct messages. Tick \"Send\" "
		                    "for the key in the dashboard (it is off by default).\n"
		                  : "The key is not allowed to subscribe. Tick \"Subscribe\" and "
		                    "\"Presence\" for the key in the dashboard.\n");
		return true;
	}
	if (code == "channel_not_authorized") {
		std::cout << "The key's channel access does not cover session channels. Allow "
		             "\"session-*\" (or all channels) for the key in the dashboard.\n";
		return true;
	}
	return false;
}

static int run(int argc, char **argv) {
	rtc::InitLogger(rtc::LogLevel::Warning);

	const std::string command = argc > 1 ? argv[1] : "";
	if (command != "host" && command != "join") {
		std::cerr << "Usage: realtime-signalling-demo host\n"
		             "       realtime-signalling-demo join --session <code>\n";
		return 2;
	}
	const bool offering = command == "join"; // the joiner makes the offer
	const char *name = offering ? "joiner" : "host";
	const auto timeout = std::chrono::seconds(std::stoi(option(argc, argv, "timeout", "300")));

	const RealtimeClient::Options signallingOptions = realtimeOptions(argc, argv);
	if (signallingOptions.key.empty()) {
		std::cerr << "Set REALTIME_KEY to a Realtime Messaging publishable key (see README.md).\n";
		return 2;
	}
	if (!RealtimeClient::supported()) {
		std::cerr << "This libcurl was built without WebSocket support (see README.md).\n";
		return 2;
	}

	// The session code is the channel name. Whoever knows it can join the
	// session, so the host creates a long random one and passes it only to
	// the peer it invites.
	std::string sessionCode = option(argc, argv, "session");
	if (offering && sessionCode.empty()) {
		std::cerr << "Pass the host's session code with --session <code>.\n";
		return 2;
	}
	if (!offering && sessionCode.empty())
		sessionCode = newSessionCode();
	const std::string channelName = "session-" + sessionCode;
	if (!offering)
		std::cout << "Session code: " << sessionCode << "\n"
		          << "Start the other peer with: realtime-signalling-demo join --session "
		          << sessionCode << "\n";

	// Declared in this order so that the tunnel outlives the peer connection
	// and the shared state outlives the callbacks that use it.
	std::unique_ptr<TurnTlsTunnel> tunnel;
	Session session;
	std::string remoteId; // guarded by session.mutex; read by callbacks
	RealtimeClient signalling(signallingOptions);
	std::shared_ptr<rtc::PeerConnection> pc;
	std::shared_ptr<rtc::DataChannel> channel;

	std::string localId;
	std::set<std::string> ownIds;  // every peerId this process has had
	std::set<std::string> present; // the other peers in the session channel
	std::set<std::string> tried;   // peers that did not answer an offer
	std::string turnUsername, turnCredential;
	bool remoteDescriptionSet = false;
	std::vector<rtc::Candidate> earlyCandidates; // received before the description
	Clock::time_point offerSentAt;
	int reconnects = 0;
	std::chrono::milliseconds retryAfter{0};
	const auto deadline = Clock::now() + timeout;
	const auto answerTimeout = std::chrono::seconds(10);

	auto remote = [&] {
		std::lock_guard<std::mutex> lock(session.mutex);
		return remoteId;
	};
	auto connected = [&] {
		std::lock_guard<std::mutex> lock(session.mutex);
		return offering ? session.open : session.incoming != nullptr;
	};
	auto applyRemoteDescription = [&](const std::string &sdp, const char *type) {
		pc->setRemoteDescription(rtc::Description(sdp, type));
		remoteDescriptionSet = true;
		for (auto &candidate : earlyCandidates)
			pc->addRemoteCandidate(std::move(candidate));
		earlyCandidates.clear();
	};
	auto makePeerConnection = [&] {
		pc = std::make_shared<rtc::PeerConnection>(
		    relayOnlyConfig(*tunnel, turnUsername, turnCredential));
		auto candidates = watch(name, *pc, session);
		// Descriptions and candidates go to the other peer as direct
		// messages. The payload layout is this application's choice.
		pc->onLocalDescription([&signalling, remote](rtc::Description description) {
			signalling.sendTo(remote(), {{"kind", description.typeString()},
			                             {"sdp", std::string(description)}});
		});
		pc->onLocalCandidate([&signalling, remote, name, candidates](rtc::Candidate candidate) {
			std::cout << name << " candidate: " << std::string(candidate) << "\n";
			++*candidates;
			signalling.sendTo(remote(),
			                  {{"kind", "ice"},
			                   {"candidate",
			                    {{"candidate", candidate.candidate()}, {"sdpMid", candidate.mid()}}}});
		});
		if (!offering)
			echoIncoming(*pc, session);
	};
	// Gives up on the current peer and starts again with a fresh peer
	// connection: the peer is gone, did not answer, or sent something unusable.
	auto restartNegotiation = [&](const std::string &reason) {
		std::cout << name << ": " << reason << "\n";
		{
			std::lock_guard<std::mutex> lock(session.mutex);
			if (offering && !remoteId.empty())
				tried.insert(remoteId);
			remoteId.clear();
		}
		channel.reset();
		pc->close();
		makePeerConnection();
		remoteDescriptionSet = false;
		earlyCandidates.clear();
	};
	// The joiner offers to one peer at a time, skipping itself and peers that
	// did not answer (another joiner does not answer offers).
	auto offerToNextPeer = [&] {
		if (!offering || !pc || !remote().empty())
			return;
		for (const std::string &peerId : present) {
			if (ownIds.count(peerId) || tried.count(peerId))
				continue;
			std::cout << name << ": found peer " << peerId << ", sending an offer\n";
			{
				std::lock_guard<std::mutex> lock(session.mutex);
				remoteId = peerId;
			}
			offerSentAt = Clock::now();
			channel = openSendingChannel(*pc, session); // starts the offer
			return;
		}
	};

	signalling.open();
	std::cout << name << ": connecting to Realtime Messaging\n";

	// Signalling runs on this thread until the data channel is open.
	while (!connected()) {
		{
			std::lock_guard<std::mutex> lock(session.mutex);
			if (session.failed) {
				std::cout << "FAIL: the data channel did not open\n";
				return 1;
			}
		}
		if (Clock::now() > deadline) {
			std::cout << "FAIL: not connected to a peer within " << timeout.count() << " s\n";
			return 1;
		}
		if (offering && !remote().empty() && !remoteDescriptionSet &&
		    Clock::now() - offerSentAt > answerTimeout) {
			restartNegotiation("no answer from " + remote() + ", trying another peer");
			offerToNextPeer();
		}
		const auto received = signalling.next(std::chrono::milliseconds(200));
		if (!received)
			continue;
		const json &frame = *received;
		const std::string type = frame.value("type", "");

		if (type == "welcome") {
			localId = frame.value("peerId", "");
			ownIds.insert(localId);
			reconnects = 0;
			present.clear(); // the presence after subscribing lists everyone again
			std::cout << name << ": connected as " << localId << "\n";

			if (!pc) {
				// TURN credentials arrive with the welcome when the key has
				// "Auto-inject TURN" enabled; otherwise use the ones given.
				auto tunnelSettings = tunnelOptions(argc, argv);
				turnUsername = option(argc, argv, "turn-username");
				turnCredential = option(argc, argv, "turn-credential");
				if (const auto turn = turnServerFromWelcome(frame)) {
					turnUsername = turn->username;
					turnCredential = turn->credential;
					if (option(argc, argv, "turn-host").empty())
						tunnelSettings.host = turn->host; // an explicit TURN_HOST wins
					std::cout << name << ": TURN credential received from Realtime Messaging\n";
				} else if (turnUsername.empty() || turnCredential.empty()) {
					std::cout << "FAIL: the welcome carried no TURN servers. Enable \"Auto-inject "
					             "TURN\" on the key, or set TURN_USERNAME and TURN_CREDENTIAL.\n";
					return 1;
				}

				tunnel = std::make_unique<TurnTlsTunnel>(tunnelSettings);
				tunnel->start();
				std::cout << "Tunnel listening on 127.0.0.1:" << tunnel->localPort() << " for "
				          << tunnelSettings.host << "\n";
				makePeerConnection();
			}

			// The service does not remember subscriptions across connections.
			signalling.subscribe(channelName);

		} else if (type == "presence") {
			// The first presence after subscribing lists who is already
			// there; later ones are changes.
			for (const auto &peer : frame.value("joined", json::array()))
				present.insert(peer.value("peerId", ""));
			for (const auto &peer : frame.value("left", json::array())) {
				const std::string peerId = peer.value("peerId", "");
				present.erase(peerId);
				// The other peer leaves the channel as soon as its side of
				// the data channel is up, which can be just before this side
				// reports the same. Leaving only matters while its
				// description is missing.
				if (!peerId.empty() && peerId == remote() && !remoteDescriptionSet)
					restartNegotiation("peer " + peerId + " left before answering");
			}
			present.erase("");
			offerToNextPeer();

		} else if (type == "direct") {
			const std::string from = frame.value("from", "");
			const json data = frame.value("data", json::object());
			const std::string kind = data.value("kind", "");
			if (kind == "offer" && !offering && remote().empty()) {
				std::cout << name << ": offer received from " << from << "\n";
				{
					std::lock_guard<std::mutex> lock(session.mutex);
					remoteId = from;
				}
				try {
					applyRemoteDescription(data.value("sdp", ""), "offer"); // answers automatically
				} catch (const std::exception &e) {
					restartNegotiation(std::string("ignoring an unusable offer: ") + e.what());
				}
			} else if (kind == "answer" && offering && from == remote() && !remoteDescriptionSet) {
				std::cout << name << ": answer received\n";
				try {
					applyRemoteDescription(data.value("sdp", ""), "answer");
				} catch (const std::exception &e) {
					restartNegotiation(std::string("ignoring an unusable answer: ") + e.what());
					offerToNextPeer();
				}
			} else if (kind == "ice" && from == remote()) {
				// Same layout as a browser's RTCIceCandidate.toJSON().
				const json candidate = data.value("candidate", json::object());
				if (!candidate.is_object())
					continue;
				rtc::Candidate parsed(candidate.value("candidate", ""),
				                      candidate.value("sdpMid", "0"));
				if (remoteDescriptionSet)
					pc->addRemoteCandidate(std::move(parsed));
				else
					earlyCandidates.push_back(std::move(parsed));
			}

		} else if (type == "error") {
			if (explainError(frame))
				return 1;
			// The peer the offer went to is not connected any more, for
			// example a stale entry in the presence list.
			if (frame.value("code", "") == "peer_not_found" && offering && !remote().empty() &&
			    !remoteDescriptionSet) {
				present.erase(remote());
				restartNegotiation("peer " + remote() + " is not connected, trying another peer");
				offerToNextPeer();
			}

		} else if (type == "going_away") {
			// The service is restarting; it says when to come back.
			retryAfter = std::chrono::milliseconds(frame.value("retryAfterMs", 1000));

		} else if (type == "closed") {
			if (explainClosed(frame, !localId.empty()))
				return 1;
			if (!remote().empty()) {
				// Descriptions may already be exchanged, in which case ICE
				// still completes. A new connection would get a new peerId,
				// so the negotiation cannot be resumed over it.
				std::cout << name << ": signalling connection lost during negotiation\n";
				continue;
			}
			// Still waiting for a peer: reconnect with backoff and subscribe
			// again.
			if (++reconnects > 6) {
				std::cout << "FAIL: the signalling connection keeps closing\n";
				return 1;
			}
			auto delay = std::chrono::milliseconds(std::min(30000, 500 << (reconnects - 1)));
			delay = std::max(delay, retryAfter);
			delay += std::chrono::milliseconds(std::random_device{}() % (delay.count() / 5 + 1));
			retryAfter = std::chrono::milliseconds(0);
			std::cout << name << ": signalling connection closed, reconnecting in " << delay.count()
			          << " ms\n";
			std::this_thread::sleep_for(delay);
			signalling.open();
		}
	}

	// Connected. Signalling is no longer needed.
	signalling.close();
	printSelectedPair(name, *pc);

	bool ok;
	if (offering) {
		ok = sendDatagrams(*channel, session);
	} else {
		// Wait for the joiner to finish and close the channel.
		std::unique_lock<std::mutex> lock(session.mutex);
		session.changed.wait_for(lock, std::chrono::seconds(60), [&] { return session.peerClosed; });
		ok = session.echoedBack > 0;
		std::cout << (ok ? "OK" : "FAIL") << ": echoed " << session.echoedBack
		          << " datagrams back through the relay\n";
	}
	pc->close();
	return ok ? 0 : 1;
}

int main(int argc, char **argv) {
	try {
		return run(argc, argv);
	} catch (const std::exception &e) {
		std::cerr << "FAIL: " << e.what() << "\n";
		return 1;
	}
}
