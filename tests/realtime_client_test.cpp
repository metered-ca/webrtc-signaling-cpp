// Tests for RealtimeClient against a small in-process stand-in for the
// Realtime Messaging service, directly and through an HTTP CONNECT proxy that
// requires authentication. The stand-in implements only what signalling
// uses: welcome, subscribe with presence, and send with direct delivery.
//
//   realtime-client-test                 run the tests
//   realtime-client-test --serve 9292    run the stand-in on ws://localhost:9292,
//                                        to try the demo without a key (it
//                                        passes TURN_USERNAME / TURN_CREDENTIAL
//                                        on in the welcome, if they are set;
//                                        STANDIN_GHOST=1 adds a peer that is
//                                        listed as present but not connected)
//   realtime-client-test --bad-offer 9292 <code>
//                                        join session <code> on the stand-in
//                                        and send every peer an unusable offer
#include "RealtimeClient.h"

#include <rtc/rtc.hpp>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <initializer_list>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

using json = nlohmann::json;
using namespace std::chrono_literals;

static int failures = 0;
#define CHECK(condition)                                                                       \
	do {                                                                                       \
		if (!(condition)) {                                                                    \
			std::cout << "    CHECK FAILED line " << __LINE__ << ": " #condition "\n";         \
			++failures;                                                                        \
		}                                                                                      \
	} while (0)

// ---- stand-in service ---------------------------------------------------------

class FakeRealtimeService {
public:
	explicit FakeRealtimeService(uint16_t port = 0, json welcomeMetadata = nullptr)
	    : mWelcomeMetadata(std::move(welcomeMetadata)) {
		rtc::WebSocketServer::Configuration config;
		config.port = port;
		config.bindAddress = "127.0.0.1";
		mServer = std::make_unique<rtc::WebSocketServer>(config);
		mServer->onClient([this](std::shared_ptr<rtc::WebSocket> client) { accept(client); });
	}

	~FakeRealtimeService() {
		mServer->stop();
		std::map<std::string, std::shared_ptr<rtc::WebSocket>> peers;
		{
			std::lock_guard<std::mutex> lock(mMutex);
			peers.swap(mPeers);
		}
		// Not under the lock: this waits for callbacks that take it.
		for (auto &peer : peers) {
			peer.second->resetCallbacks(); // they use this object
			peer.second->close();
		}
	}

	std::string url() const { return "ws://localhost:" + std::to_string(mServer->port()); }
	uint16_t port() const { return mServer->port(); }
	// Number of clients that completed the WebSocket handshake.
	int connections() const { return mConnections; }

	// Closes every connection, as a restart of the service would.
	void dropAll() {
		std::map<std::string, std::shared_ptr<rtc::WebSocket>> peers;
		{
			std::lock_guard<std::mutex> lock(mMutex);
			peers = mPeers;
		}
		for (auto &peer : peers) {
			leave(peer.first); // at once, so the next subscriber sees it gone
			peer.second->close();
		}
	}

private:
	void accept(std::shared_ptr<rtc::WebSocket> client) {
		std::string peerId;
		{
			std::lock_guard<std::mutex> lock(mMutex);
			peerId = "pk-conn-" + std::to_string(++mCounter);
			mPeers[peerId] = client;
		}
		std::weak_ptr<rtc::WebSocket> weak = client;
		client->onOpen([this, weak, peerId] {
			++mConnections;
			json welcome = {{"type", "welcome"},
			                {"peerId", peerId},
			                {"expiresAt", nullptr},
			                {"serverTime", 0},
			                {"maxMessageSize", 65536}};
			if (!mWelcomeMetadata.is_null())
				welcome["metadata"] = mWelcomeMetadata;
			if (auto client = weak.lock())
				client->send(welcome.dump());
		});
		client->onMessage([this, peerId](rtc::message_variant message) {
			if (const auto *text = std::get_if<std::string>(&message))
				handle(peerId, json::parse(*text, nullptr, false));
		});
		client->onClosed([this, peerId] { leave(peerId); });
	}

	void sendTo(const std::string &peerId, const json &frame) {
		std::shared_ptr<rtc::WebSocket> peer;
		{
			std::lock_guard<std::mutex> lock(mMutex);
			const auto found = mPeers.find(peerId);
			if (found != mPeers.end())
				peer = found->second;
		}
		if (peer && peer->isOpen())
			peer->send(frame.dump());
	}

	void handle(const std::string &peerId, const json &frame) {
		if (!frame.is_object())
			return;
		const std::string type = frame.value("type", "");
		const json requestId = frame.value("requestId", json());
		auto reply = [&](json response) {
			if (!requestId.is_null())
				response["requestId"] = requestId;
			sendTo(peerId, response);
		};

		if (type == "subscribe") {
			const std::string channel = frame.value("channel", "");
			json roster = json::array();
			std::set<std::string> others;
			{
				std::lock_guard<std::mutex> lock(mMutex);
				others = mChannels[channel];
				mChannels[channel].insert(peerId);
			}
			others.erase(peerId);
			if (std::getenv("STANDIN_GHOST"))
				roster.push_back({{"peerId", "a-ghost-peer"}}); // listed, never connected
			for (const auto &other : others)
				roster.push_back({{"peerId", other}});
			reply({{"type", "ack"}, {"ok", true}});
			sendTo(peerId, {{"type", "presence"},
			                {"channel", channel},
			                {"joined", roster},
			                {"left", json::array()}});
			for (const auto &other : others)
				sendTo(other, {{"type", "presence"},
				               {"channel", channel},
				               {"joined", json::array({{{"peerId", peerId}}})},
				               {"left", json::array()}});
		} else if (type == "send") {
			const std::string to = frame.value("to", "");
			bool online;
			{
				std::lock_guard<std::mutex> lock(mMutex);
				online = mPeers.count(to) > 0;
			}
			if (!online) {
				reply({{"type", "error"}, {"code", "peer_not_found"}, {"message", "not connected"}});
				return;
			}
			sendTo(to, {{"type", "direct"}, {"from", peerId}, {"data", frame.value("data", json())}});
			reply({{"type", "ack"}, {"ok", true}});
		} else {
			reply({{"type", "error"}, {"code", "unknown_type"}});
		}
	}

	void leave(const std::string &peerId) {
		std::map<std::string, std::set<std::string>> notify;
		{
			std::lock_guard<std::mutex> lock(mMutex);
			mPeers.erase(peerId);
			for (auto &channel : mChannels)
				if (channel.second.erase(peerId))
					notify[channel.first] = channel.second;
		}
		for (const auto &channel : notify)
			for (const auto &other : channel.second)
				sendTo(other, {{"type", "presence"},
				               {"channel", channel.first},
				               {"joined", json::array()},
				               {"left", json::array({{{"peerId", peerId}}})}});
	}

	const json mWelcomeMetadata;
	std::mutex mMutex;
	int mCounter = 0;
	std::atomic<int> mConnections{0};
	std::map<std::string, std::shared_ptr<rtc::WebSocket>> mPeers;
	std::map<std::string, std::set<std::string>> mChannels;
	std::unique_ptr<rtc::WebSocketServer> mServer; // last: destroyed first
};

// ---- HTTP CONNECT proxy with Basic authentication ------------------------------

// Accepts "CONNECT <host>:<port>" with the credentials user:pass and relays
// to 127.0.0.1:<port>. Anything else gets 407.
class ConnectProxy {
public:
	ConnectProxy() {
		mListener = socket(AF_INET, SOCK_STREAM, 0);
		sockaddr_in addr{};
		addr.sin_family = AF_INET;
		addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		socklen_t len = sizeof(addr);
		bind(mListener, reinterpret_cast<sockaddr *>(&addr), sizeof(addr));
		listen(mListener, 16);
		getsockname(mListener, reinterpret_cast<sockaddr *>(&addr), &len);
		mPort = ntohs(addr.sin_port);
		mThread = std::thread([this] { run(); });
	}

	~ConnectProxy() {
		mStop = true;
		mThread.join();
		for (auto &connection : mConnections)
			connection.join();
		close(mListener);
	}

	std::string url() const { return "http://127.0.0.1:" + std::to_string(mPort); }
	uint16_t port() const { return mPort; }
	int requests() const { return mRequests; } // CONNECT requests received
	int tunnels() const { return mTunnels; }   // of those, authorized and connected

private:
	void run() {
		while (!mStop) {
			pollfd fd{mListener, POLLIN, 0};
			if (poll(&fd, 1, 50) <= 0)
				continue;
			int client = accept(mListener, nullptr, nullptr);
			if (client >= 0)
				mConnections.emplace_back([this, client] { serve(client); });
		}
	}

	void serve(int client) {
		std::string request;
		char buffer[4096];
		while (request.find("\r\n\r\n") == std::string::npos) {
			pollfd fd{client, POLLIN, 0};
			if (mStop || poll(&fd, 1, 50) < 0)
				break;
			if (!(fd.revents & (POLLIN | POLLHUP)))
				continue;
			const auto n = recv(client, buffer, sizeof(buffer), 0);
			if (n <= 0)
				break;
			request.append(buffer, static_cast<size_t>(n));
		}
		int port = 0;
		if (std::sscanf(request.c_str(), "CONNECT %*[^:]:%d ", &port) != 1) {
			close(client);
			return;
		}
		++mRequests;
		// "dXNlcjpwYXNz" is base64 of "user:pass".
		if (request.find("Proxy-Authorization: Basic dXNlcjpwYXNz\r\n") == std::string::npos) {
			const char denied[] = "HTTP/1.1 407 Proxy Authentication Required\r\n"
			                      "Proxy-Authenticate: Basic realm=\"test\"\r\n"
			                      "Content-Length: 0\r\nConnection: close\r\n\r\n";
			send(client, denied, sizeof(denied) - 1, 0);
			close(client);
			return;
		}

		int upstream = socket(AF_INET, SOCK_STREAM, 0);
		sockaddr_in addr{};
		addr.sin_family = AF_INET;
		addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		addr.sin_port = htons(static_cast<uint16_t>(port));
		if (connect(upstream, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
			close(upstream);
			close(client);
			return;
		}
		++mTunnels;
		const char established[] = "HTTP/1.1 200 Connection established\r\n\r\n";
		send(client, established, sizeof(established) - 1, 0);

		// Relay until either side closes.
		for (bool open = true; open && !mStop;) {
			pollfd fds[2] = {{client, POLLIN, 0}, {upstream, POLLIN, 0}};
			if (poll(fds, 2, 50) <= 0)
				continue;
			for (int i = 0; i < 2 && open; ++i) {
				if (!fds[i].revents)
					continue;
				const auto n = recv(fds[i].fd, buffer, sizeof(buffer), 0);
				if (n <= 0 || send(fds[1 - i].fd, buffer, static_cast<size_t>(n), 0) != n)
					open = false;
			}
		}
		close(upstream);
		close(client);
	}

	int mListener;
	uint16_t mPort;
	std::atomic<bool> mStop{false};
	std::atomic<int> mRequests{0};
	std::atomic<int> mTunnels{0};
	std::thread mThread;
	std::vector<std::thread> mConnections; // used by the accept thread only
};

// Sets environment variables for the lifetime of the object.
class ScopedEnvironment {
public:
	ScopedEnvironment(std::initializer_list<std::pair<const char *, std::string>> variables) {
		for (const auto &variable : variables) {
			setenv(variable.first, variable.second.c_str(), 1);
			mNames.push_back(variable.first);
		}
	}
	~ScopedEnvironment() {
		for (const char *name : mNames)
			unsetenv(name);
	}

private:
	std::vector<const char *> mNames;
};

// ---- helpers --------------------------------------------------------------------

// The next frame of the given type, skipping others (acks, for example).
static json expect(RealtimeClient &client, const std::string &type) {
	const auto deadline = std::chrono::steady_clock::now() + 5s;
	while (std::chrono::steady_clock::now() < deadline) {
		const auto frame = client.next(200ms);
		if (frame && frame->value("type", "") == type)
			return *frame;
	}
	std::cout << "    no \"" << type << "\" frame within 5 s\n";
	++failures;
	return json::object();
}

static RealtimeClient::Options optionsFor(const FakeRealtimeService &service) {
	RealtimeClient::Options options;
	options.url = service.url();
	options.key = "pk_live_test key/with+chars"; // must be URL-encoded by the client
	return options;
}

static void run(const char *name, const std::function<void()> &test) {
	const int before = failures;
	test();
	std::cout << (failures == before ? "PASS  " : "FAIL  ") << name << "\n";
}

// ---- tests ------------------------------------------------------------------------

int main(int argc, char **argv) {
	signal(SIGPIPE, SIG_IGN);
	rtc::InitLogger(rtc::LogLevel::Error);
	if (!RealtimeClient::supported()) {
		std::cout << "this libcurl has no WebSocket support\n";
		return 1;
	}

	if (argc == 3 && std::string(argv[1]) == "--serve") {
		json metadata = nullptr;
		const char *username = std::getenv("TURN_USERNAME");
		const char *credential = std::getenv("TURN_CREDENTIAL");
		if (username && credential)
			metadata = {{"iceServers",
			             json::array({{{"urls", "turns:global.relay.metered.ca:443?transport=tcp"},
			                           {"username", username},
			                           {"credential", credential}}})}};
		FakeRealtimeService service(static_cast<uint16_t>(std::stoi(argv[2])), metadata);
		std::cout << "stand-in service on " << service.url() << " (Ctrl-C to stop)\n";
		for (;;)
			std::this_thread::sleep_for(1h);
	}

	if (argc == 4 && std::string(argv[1]) == "--bad-offer") {
		RealtimeClient::Options options;
		options.url = "ws://localhost:" + std::string(argv[2]);
		options.key = "pk_live_test";
		RealtimeClient client(options);
		client.open();
		expect(client, "welcome");
		client.subscribe("session-" + std::string(argv[3]));
		const json roster = expect(client, "presence");
		for (const auto &peer : roster.value("joined", json::array())) {
			client.sendTo(peer.value("peerId", ""), {{"kind", "offer"}, {"sdp", "this is not SDP"}});
			std::cout << "sent an unusable offer to " << peer.value("peerId", "") << "\n";
		}
		std::this_thread::sleep_for(1s);
		return 0;
	}

	run("TURN server is read from the welcome", [] {
		const json welcome = {
		    {"type", "welcome"},
		    {"metadata",
		     {{"iceServers",
		       json::array({{{"urls", json::array({"stun:stun.relay.metered.ca:80"})}},
		                    {{"urls", json::array({"turn:jp.relay.metered.ca:80",
		                                           "turns:jp.relay.metered.ca:443?transport=tcp"})},
		                     {"username", "user"},
		                     {"credential", "secret"}}})}}}};
		const auto turn = turnServerFromWelcome(welcome);
		CHECK(turn.has_value());
		CHECK(turn && turn->host == "jp.relay.metered.ca");
		CHECK(turn && turn->username == "user" && turn->credential == "secret");

		// "urls" as a plain string, with a query and no port.
		const auto single = turnServerFromWelcome(
		    {{"metadata",
		      {{"iceServers", json::array({{{"urls", "turns:global.relay.metered.ca?transport=tcp"},
		                                    {"username", "u"},
		                                    {"credential", "c"}}})}}}});
		CHECK(single && single->host == "global.relay.metered.ca");

		// Nothing usable: no metadata, STUN only, or TURN without a credential.
		CHECK(!turnServerFromWelcome({{"type", "welcome"}}));
		CHECK(!turnServerFromWelcome(
		    {{"metadata", {{"iceServers", json::array({{{"urls", "stun:stun.relay.metered.ca:80"}}})}}}}));
		CHECK(!turnServerFromWelcome(
		    {{"metadata", {{"iceServers", json::array({{{"urls", "turn:global.relay.metered.ca:80"}}})}}}}));
		CHECK(!turnServerFromWelcome({{"metadata", {{"iceServers", "not an array"}}}}));
	});

	run("welcome, subscribe and presence in both join orders", [] {
		FakeRealtimeService service;
		RealtimeClient first(optionsFor(service)), second(optionsFor(service));

		first.open();
		const std::string firstId = expect(first, "welcome").value("peerId", "");
		CHECK(!firstId.empty());
		CHECK(first.subscribe("room"));
		// The first presence is the roster, sent even when it is empty.
		CHECK(expect(first, "presence").value("joined", json()) == json::array());

		second.open();
		const std::string secondId = expect(second, "welcome").value("peerId", "");
		CHECK(secondId != firstId);
		CHECK(second.subscribe("room"));
		// The newcomer sees who is already there; the other one sees it join.
		CHECK(expect(second, "presence").value("joined", json()) ==
		      json::array({{{"peerId", firstId}}}));
		CHECK(expect(first, "presence").value("joined", json()) ==
		      json::array({{{"peerId", secondId}}}));
	});

	run("a direct message arrives with the sender's peerId", [] {
		FakeRealtimeService service;
		RealtimeClient alice(optionsFor(service)), bob(optionsFor(service));
		alice.open();
		bob.open();
		const std::string aliceId = expect(alice, "welcome").value("peerId", "");
		const std::string bobId = expect(bob, "welcome").value("peerId", "");

		const json offer = {{"kind", "offer"}, {"sdp", std::string(20000, 'x') + "\r\n"}};
		CHECK(alice.sendTo(bobId, offer));
		const json direct = expect(bob, "direct");
		CHECK(direct.value("from", "") == aliceId);
		CHECK(direct.value("data", json()) == offer);
		CHECK(expect(alice, "ack").value("requestId", "").rfind("send-", 0) == 0);
	});

	run("sending to a peer that is not connected reports peer_not_found", [] {
		FakeRealtimeService service;
		RealtimeClient alice(optionsFor(service));
		alice.open();
		expect(alice, "welcome");
		CHECK(alice.sendTo("nobody", {{"kind", "offer"}}));
		const json error = expect(alice, "error");
		CHECK(error.value("code", "") == "peer_not_found");
		CHECK(error.value("requestId", "").rfind("send-", 0) == 0);
	});

	run("after the connection drops, open() reconnects with a new peerId", [] {
		FakeRealtimeService service;
		RealtimeClient waiting(optionsFor(service)), other(optionsFor(service));
		waiting.open();
		const std::string oldId = expect(waiting, "welcome").value("peerId", "");
		waiting.subscribe("room");
		expect(waiting, "presence");
		CHECK(waiting.sendTo(oldId, {{"kind", "noop"}}));

		service.dropAll();
		expect(waiting, "closed");
		CHECK(!waiting.subscribe("room")); // not connected: the caller must reopen

		waiting.open();
		const std::string newId = expect(waiting, "welcome").value("peerId", "");
		CHECK(!newId.empty() && newId != oldId);
		// The service forgot the subscription, so subscribe again.
		CHECK(waiting.subscribe("room"));
		CHECK(expect(waiting, "presence").value("joined", json()) == json::array());

		other.open();
		expect(other, "welcome");
		other.subscribe("room");
		CHECK(expect(other, "presence").value("joined", json()) ==
		      json::array({{{"peerId", newId}}}));
	});

	run("a failed connection reports closed", [] {
		uint16_t port;
		{
			FakeRealtimeService service;
			port = service.port();
		} // stopped: nothing listens on that port now
		RealtimeClient::Options options;
		options.url = "ws://localhost:" + std::to_string(port);
		options.key = "pk_live_test";
		RealtimeClient client(options);
		client.open();
		const json closed = expect(client, "closed");
		CHECK(!closed.value("reason", "").empty());
		CHECK(!client.sendTo("anyone", {{"kind", "offer"}}));
	});

	// ---- proxy: authentication, and independence from the environment ----
	//
	// Each case connects and reports whether the welcome arrived, and how
	// many connections reached the proxy and the service.
	ConnectProxy proxy;
	FakeRealtimeService service;
	struct Outcome {
		bool welcomed;
		int proxyStatus, proxyRequests, proxyTunnels, serviceConnections;
	};
	auto attempt = [&](const std::string &proxyUrl, const std::string &password) {
		RealtimeClient::Options options = optionsFor(service);
		options.proxy = proxyUrl;
		if (!proxyUrl.empty()) {
			options.proxyUsername = "user";
			options.proxyPassword = password;
		}
		const int requests = proxy.requests(), tunnels = proxy.tunnels(),
		          connections = service.connections();
		RealtimeClient client(options);
		client.open();
		Outcome outcome{false, 0, 0, 0, 0};
		const auto deadline = std::chrono::steady_clock::now() + 5s;
		while (std::chrono::steady_clock::now() < deadline) {
			const auto frame = client.next(200ms);
			if (!frame)
				continue;
			outcome.welcomed = frame->value("type", "") == "welcome";
			outcome.proxyStatus = frame->value("proxyStatus", 0);
			break;
		}
		client.close();
		outcome.proxyRequests = proxy.requests() - requests;
		outcome.proxyTunnels = proxy.tunnels() - tunnels;
		outcome.serviceConnections = service.connections() - connections;
		return outcome;
	};

	run("connects through a proxy that requires authentication", [&] {
		const Outcome outcome = attempt(proxy.url(), "pass");
		CHECK(outcome.welcomed);
		CHECK(outcome.proxyTunnels == 1);
		CHECK(outcome.serviceConnections == 1);
	});

	run("a wrong proxy password is reported and nothing reaches the service", [&] {
		const Outcome outcome = attempt(proxy.url(), "wrong");
		CHECK(!outcome.welcomed);
		CHECK(outcome.proxyStatus == 407);
		CHECK(outcome.proxyTunnels == 0);
		CHECK(outcome.serviceConnections == 0);
	});

	// With a proxy configured, every connection goes through it, whatever the
	// NO_PROXY variables say.
	for (const char *name : {"NO_PROXY", "no_proxy"})
		for (const char *value : {"*", "localhost", "localhost,127.0.0.1"}) {
			const std::string label = std::string(name) + "=" + value;
			run(("configured proxy is used despite " + label).c_str(), [&] {
				ScopedEnvironment environment({{name, value}});
				const Outcome outcome = attempt(proxy.url(), "pass");
				CHECK(outcome.welcomed);
				CHECK(outcome.proxyTunnels == 1);
				CHECK(outcome.serviceConnections == 1); // the proxy's connection, no other
			});
			run(("wrong proxy password fails closed despite " + label).c_str(), [&] {
				ScopedEnvironment environment({{name, value}});
				const Outcome outcome = attempt(proxy.url(), "wrong");
				CHECK(!outcome.welcomed);
				CHECK(outcome.proxyRequests >= 1);
				CHECK(outcome.proxyTunnels == 0);
				CHECK(outcome.serviceConnections == 0); // no direct connection
			});
		}

	run("configured proxy is used despite other proxy variables", [&] {
		const std::string dead = "http://127.0.0.1:9"; // nothing listens there
		ScopedEnvironment environment({{"HTTP_PROXY", dead}, {"http_proxy", dead},
		                               {"HTTPS_PROXY", dead}, {"https_proxy", dead},
		                               {"ALL_PROXY", dead}, {"all_proxy", dead},
		                               {"WS_PROXY", dead}, {"ws_proxy", dead},
		                               {"NO_PROXY", "*"}});
		const Outcome outcome = attempt(proxy.url(), "pass");
		CHECK(outcome.welcomed);
		CHECK(outcome.proxyTunnels == 1);
		CHECK(outcome.serviceConnections == 1);
	});

	run("no proxy configured means direct, despite proxy variables", [&] {
		const std::string url = "http://user:pass@127.0.0.1:" + std::to_string(proxy.port());
		ScopedEnvironment environment({{"HTTP_PROXY", url}, {"http_proxy", url},
		                               {"HTTPS_PROXY", url}, {"https_proxy", url},
		                               {"ALL_PROXY", url}, {"all_proxy", url},
		                               {"WS_PROXY", url}, {"ws_proxy", url}});
		const Outcome outcome = attempt("", "");
		CHECK(outcome.welcomed);
		CHECK(outcome.proxyRequests == 0);
		CHECK(outcome.serviceConnections == 1);
	});

	std::cout << (failures ? "FAILED" : "ALL PASSED") << "\n";
	return failures ? 1 : 0;
}
