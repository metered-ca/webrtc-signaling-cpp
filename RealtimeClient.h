// RealtimeClient: a small C++ client for Metered Realtime Messaging
// (wss://rms.metered.ca/v1), built on libcurl's WebSocket support.
//
// It connects with a publishable key, queues every JSON frame the service
// sends, and offers the requests that WebRTC signalling needs: subscribe to a
// channel and send a direct message to another peer. Because the connection
// is made by libcurl, it works through an HTTP proxy that requires
// authentication, and validates the service's certificate with libcurl's
// trust store (the Windows certificate store with Schannel).
//
// Frames are read with next() from one thread of your choice, so the
// signalling logic needs no locking. subscribe() and sendTo() may be called
// from any thread.
//
// Needs a libcurl built with WebSocket support; see supported().
// The protocol is documented at https://www.metered.ca/docs/realtime-messaging/
#pragma once

#include <nlohmann/json.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

class RealtimeClient {
public:
	struct Options {
		std::string url = "wss://rms.metered.ca/v1";
		// Publishable key (pk_live_...). For signalling it needs the
		// Subscribe, Presence and Send actions.
		std::string key;

		// Optional proxy, e.g. "http://proxy.corp.example:8080". When set,
		// the connection always goes through it; the proxy environment
		// variables are ignored either way.
		std::string proxy;
		// Proxy credentials. The scheme (Basic, Digest, NTLM, Negotiate) is
		// chosen from what the proxy offers and what this libcurl supports.
		std::string proxyUsername;
		std::string proxyPassword;
		// Windows, SSPI-enabled libcurl only: authenticate to the proxy as
		// the logged-on user.
		bool proxyUseDefaultCredentials = false;

		// Optional PEM bundle of trusted CAs. Empty uses libcurl's default.
		std::string caFile;

		long connectTimeoutMs = 15000;

		// Optional. Called from the client's thread; must be thread-safe.
		std::function<void(const std::string &)> log;
		// Also forward libcurl's connection diagnostics (proxy and TLS
		// handshake details, never headers or payload) to `log`.
		bool verbose = false;
	};

	// True when the libcurl in use can speak WebSocket over TLS.
	static bool supported();

	explicit RealtimeClient(Options options);
	~RealtimeClient(); // calls close()

	RealtimeClient(const RealtimeClient &) = delete;
	RealtimeClient &operator=(const RealtimeClient &) = delete;

	// Starts a new connection and returns at once. The first frame is
	// "welcome". If the connection fails or ends, a "closed" frame is queued:
	//     {"type":"closed","reason":"...","code":4001,"status":401,"proxyStatus":407}
	// where "code" is the WebSocket close code, "status" the HTTP status with
	// which the service refused the connection and "proxyStatus" the one with
	// which the proxy did, each present only when known. Call open()
	// again to reconnect: the service does not remember subscriptions, and a
	// publishable key gets a new peerId on every connection.
	void open();
	void close();

	// The next frame, or nullopt after the timeout: one of the service's
	// (welcome, ack, error, presence, direct, message, going_away) or the
	// local "closed" frame.
	std::optional<nlohmann::json> next(std::chrono::milliseconds timeout);

	// Both return false when the connection is not open.
	bool subscribe(const std::string &channel);
	bool sendTo(const std::string &peerId, const nlohmann::json &data);

private:
	void run();
	bool sendFrame(const nlohmann::json &frame);
	void push(nlohmann::json frame);
	void log(const std::string &message) const;

	const Options mOptions;

	std::mutex mQueueMutex;
	std::condition_variable mQueueChanged;
	std::deque<nlohmann::json> mFrames;

	std::mutex mCurlMutex;   // held around every use of mCurl
	void *mCurl = nullptr;   // CURL *, non-null while the WebSocket is open
	std::atomic<bool> mStop{false};
	std::atomic<bool> mBroken{false}; // a frame could not be sent completely
	bool mVersionLogged = false;
	std::atomic<unsigned> mNextRequest{0};
	std::thread mThread;
};

// The TURN server offered in a "welcome" frame (metadata.iceServers), present
// when the key has "Auto-inject TURN" enabled.
struct TurnServerInfo {
	std::string host;
	std::string username;
	std::string credential;
};
std::optional<TurnServerInfo> turnServerFromWelcome(const nlohmann::json &welcome);
