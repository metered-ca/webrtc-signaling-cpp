// TurnTlsTunnel: a loopback TCP listener that forwards every accepted
// connection over a validated TLS connection to a TURN server, optionally
// through an HTTP CONNECT proxy.
//
// libnice has no TLS implementation for TURN, so an ICE agent built on it
// cannot use "turns:" URLs. Point the agent at
//     turn:127.0.0.1:<localPort()>?transport=tcp
// instead: the agent speaks plain TURN-over-TCP to this tunnel, and the
// tunnel carries those bytes inside TLS to the real server.
//
// Portable C++17 on top of libcurl. No other dependency.
#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <string>
#include <thread>

class TurnTlsTunnel {
public:
	struct Options {
		// TURN server hostname. It is used for DNS, for TLS SNI and for
		// certificate hostname validation, and is what an HTTP proxy is asked
		// to CONNECT to. Always pass the hostname, never a resolved IP.
		std::string host;
		uint16_t port = 443;

		// Optional proxy, e.g. "http://proxy.corp.example:8080". Use the
		// proxy's hostname if it authenticates with Kerberos. When set, every
		// connection goes through it. Empty means a direct connection. The
		// proxy environment variables (HTTPS_PROXY, ALL_PROXY, NO_PROXY and
		// so on) are ignored in both cases.
		std::string proxy;
		// Proxy credentials. The scheme (Basic, Digest, NTLM, Negotiate) is
		// chosen from what the proxy offers and what this libcurl supports.
		std::string proxyUsername;
		std::string proxyPassword;
		// Windows, SSPI-enabled libcurl only: authenticate to the proxy as
		// the logged-on user (NTLM/Kerberos single sign-on).
		bool proxyUseDefaultCredentials = false;

		// Optional PEM bundle of trusted CAs. Empty uses libcurl's default
		// trust store (the Windows certificate store with Schannel).
		std::string caFile;

		long connectTimeoutMs = 15000;

		// Optional. Called from tunnel threads; must be thread-safe and must
		// not call stop().
		std::function<void(const std::string &)> log;
		// Also forward libcurl's connection diagnostics (proxy and TLS
		// handshake details, never headers or payload) to `log`. These
		// include the proxy username, but never the password.
		bool verbose = false;
	};

	explicit TurnTlsTunnel(Options options);
	~TurnTlsTunnel(); // calls stop()

	TurnTlsTunnel(const TurnTlsTunnel &) = delete;
	TurnTlsTunnel &operator=(const TurnTlsTunnel &) = delete;

	// Binds 127.0.0.1 on an ephemeral port and starts accepting.
	// Throws std::runtime_error on failure.
	void start();

	// Closes the listener and every tunnelled connection, then joins the
	// tunnel threads. TURN allocations made through the tunnel end with it.
	void stop();

	// The loopback port to give to the ICE agent. Valid after start().
	uint16_t localPort() const { return mLocalPort; }

private:
	struct Connection {
		std::thread thread;
		std::atomic<bool> done{false};
	};

	void acceptLoop();
	void serve(std::intptr_t local, Connection *self);
	void reap(bool all);
	void log(const std::string &message) const;

	const Options mOptions;
	std::intptr_t mListener = -1;
	uint16_t mLocalPort = 0;
	std::atomic<bool> mStop{false};
	std::thread mAcceptThread;
	std::mutex mMutex;
	std::list<Connection> mConnections;
};
