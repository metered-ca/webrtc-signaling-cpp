#include "TurnTlsTunnel.h"

#include <curl/curl.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <stdexcept>
#include <utility>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <cerrno>
#include <csignal>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace {

#ifdef _WIN32
using socklen = int;
void closeSocket(curl_socket_t s) { closesocket(s); }
int pollSockets(WSAPOLLFD *fds, unsigned long count, int timeoutMs) {
	return WSAPoll(fds, count, timeoutMs);
}
bool wouldBlock() { return WSAGetLastError() == WSAEWOULDBLOCK; }
void setNonBlocking(curl_socket_t s) {
	u_long on = 1;
	ioctlsocket(s, FIONBIO, &on);
}
using PollFd = WSAPOLLFD;
const int kSendFlags = 0;
#else
using socklen = socklen_t;
void closeSocket(curl_socket_t s) { close(s); }
int pollSockets(pollfd *fds, unsigned long count, int timeoutMs) {
	return poll(fds, static_cast<nfds_t>(count), timeoutMs);
}
bool wouldBlock() { return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR; }
void setNonBlocking(curl_socket_t s) { fcntl(s, F_SETFL, fcntl(s, F_GETFL, 0) | O_NONBLOCK); }
using PollFd = pollfd;
#ifdef MSG_NOSIGNAL
const int kSendFlags = MSG_NOSIGNAL;
#else
const int kSendFlags = 0;
#endif
#endif

// The stop flag is checked at least this often by every blocking wait.
const int kPollIntervalMs = 100;

void initLibraries() {
	static std::once_flag once;
	std::call_once(once, [] {
#ifdef _WIN32
		WSADATA data;
		WSAStartup(MAKEWORD(2, 2), &data);
#endif
		curl_global_init(CURL_GLOBAL_DEFAULT);
	});
}

// The host is placed in a URL, so accept only hostname / IPv4 characters.
bool isValidHost(const std::string &host) {
	return !host.empty() && std::all_of(host.begin(), host.end(), [](unsigned char c) {
		return std::isalnum(c) || c == '.' || c == '-';
	});
}

struct DebugContext {
	const std::function<void(const std::string &)> *log;
};

// Forwards libcurl's informational text only. Header and data callbacks are
// dropped on purpose: the CONNECT request carries the proxy credentials.
int onCurlDebug(CURL *, curl_infotype type, char *data, size_t size, void *userdata) {
	if (type != CURLINFO_TEXT)
		return 0;
	std::string line(data, size);
	while (!line.empty() && (line.back() == '\n' || line.back() == '\r'))
		line.pop_back();
	(*static_cast<DebugContext *>(userdata)->log)("curl: " + line);
	return 0;
}

// Aborts a pending connect when the tunnel is stopped.
int onCurlProgress(void *userdata, curl_off_t, curl_off_t, curl_off_t, curl_off_t) {
	return static_cast<std::atomic<bool> *>(userdata)->load() ? 1 : 0;
}

} // namespace

TurnTlsTunnel::TurnTlsTunnel(Options options) : mOptions(std::move(options)) {
	if (!isValidHost(mOptions.host))
		throw std::invalid_argument("TurnTlsTunnel: invalid TURN host");
}

TurnTlsTunnel::~TurnTlsTunnel() { stop(); }

void TurnTlsTunnel::log(const std::string &message) const {
	if (mOptions.log)
		mOptions.log(message);
}

void TurnTlsTunnel::start() {
	if (mAcceptThread.joinable())
		throw std::logic_error("TurnTlsTunnel: already started");
	initLibraries();

	curl_socket_t listener = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
	if (listener == CURL_SOCKET_BAD)
		throw std::runtime_error("TurnTlsTunnel: socket() failed");
#ifdef _WIN32
	// Without this another process could bind the same port on Windows.
	BOOL exclusive = TRUE;
	setsockopt(listener, SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
	           reinterpret_cast<const char *>(&exclusive), sizeof(exclusive));
#endif

	sockaddr_in addr{};
	addr.sin_family = AF_INET;
	addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	addr.sin_port = 0; // the OS picks a free port
	socklen len = sizeof(addr);
	if (bind(listener, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0 ||
	    listen(listener, 16) != 0 ||
	    getsockname(listener, reinterpret_cast<sockaddr *>(&addr), &len) != 0) {
		closeSocket(listener);
		throw std::runtime_error("TurnTlsTunnel: cannot listen on 127.0.0.1");
	}
	setNonBlocking(listener);

	// Which proxy authentication schemes work depends on how libcurl was built.
	const curl_version_info_data *info = curl_version_info(CURLVERSION_NOW);
	auto has = [info](int feature) { return (info->features & feature) ? "yes" : "no"; };
	log(std::string(curl_version()) + " | proxy auth support: NTLM " + has(CURL_VERSION_NTLM) +
	    ", Negotiate/Kerberos " + has(CURL_VERSION_SPNEGO) + ", SSPI " + has(CURL_VERSION_SSPI));

	mListener = static_cast<std::intptr_t>(listener);
	mLocalPort = ntohs(addr.sin_port);
	mStop = false;
	mAcceptThread = std::thread([this] { acceptLoop(); });
}

void TurnTlsTunnel::stop() {
	mStop = true;
	if (mAcceptThread.joinable())
		mAcceptThread.join();
	reap(true);
	if (mListener != -1) {
		closeSocket(static_cast<curl_socket_t>(mListener));
		mListener = -1;
	}
}

void TurnTlsTunnel::reap(bool all) {
	std::lock_guard<std::mutex> lock(mMutex);
	for (auto it = mConnections.begin(); it != mConnections.end();) {
		if (all || it->done) {
			it->thread.join();
			it = mConnections.erase(it);
		} else {
			++it;
		}
	}
}

void TurnTlsTunnel::acceptLoop() {
#ifndef _WIN32
	// Writing to a connection the peer has reset must not raise SIGPIPE in the
	// host application. Connection threads inherit this mask.
	sigset_t sigpipe;
	sigemptyset(&sigpipe);
	sigaddset(&sigpipe, SIGPIPE);
	pthread_sigmask(SIG_BLOCK, &sigpipe, nullptr);
#endif
	const auto listener = static_cast<curl_socket_t>(mListener);
	while (!mStop) {
		PollFd fd{};
		fd.fd = listener;
		fd.events = POLLIN;
		if (pollSockets(&fd, 1, kPollIntervalMs) <= 0)
			continue;

		curl_socket_t local = accept(listener, nullptr, nullptr);
		if (local == CURL_SOCKET_BAD)
			continue;

		reap(false);
		std::lock_guard<std::mutex> lock(mMutex);
		mConnections.emplace_back();
		Connection &connection = mConnections.back();
		connection.thread = std::thread([this, local, &connection] {
			serve(static_cast<std::intptr_t>(local), &connection);
		});
	}
}

// One tunnelled connection: connect upstream (proxy CONNECT, then TLS with
// certificate and hostname validation), then copy bytes both ways until
// either side closes. The upstream connection is never re-opened: a TURN
// allocation lives and dies with its TCP connection, so the only correct
// reaction to a broken upstream is to close the local side and let the ICE
// agent see it.
void TurnTlsTunnel::serve(std::intptr_t localHandle, Connection *self) {
	const auto local = static_cast<curl_socket_t>(localHandle);
	const std::string target = mOptions.host + ":" + std::to_string(mOptions.port);

	setNonBlocking(local);
	int on = 1;
	setsockopt(local, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char *>(&on), sizeof(on));
#ifdef SO_NOSIGPIPE
	setsockopt(local, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
#endif

	CURL *curl = curl_easy_init();
	char error[CURL_ERROR_SIZE] = "";
	DebugContext debug{&mOptions.log};
	const std::string url = "https://" + target;

	curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
	// Proxy negotiation and the TLS handshake only; no HTTP request is sent.
	curl_easy_setopt(curl, CURLOPT_CONNECT_ONLY, 1L);
	// These are libcurl's defaults. They are set explicitly because the
	// tunnel is the only place the server's identity is checked.
	curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 1L);
	curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 2L);
	curl_easy_setopt(curl, CURLOPT_SSL_ENABLE_ALPN, 0L); // the payload is TURN, not HTTP
	if (!mOptions.caFile.empty())
		curl_easy_setopt(curl, CURLOPT_CAINFO, mOptions.caFile.c_str());

	// An empty string disables the proxy environment variables.
	curl_easy_setopt(curl, CURLOPT_PROXY, mOptions.proxy.c_str());
	if (!mOptions.proxy.empty()) {
		// An empty list makes libcurl use the proxy for every host. Without
		// it, a NO_PROXY environment variable that matches the TURN host
		// would silently turn this into a direct connection.
		curl_easy_setopt(curl, CURLOPT_NOPROXY, "");
		curl_easy_setopt(curl, CURLOPT_HTTPPROXYTUNNEL, 1L);
		curl_easy_setopt(curl, CURLOPT_PROXYAUTH, static_cast<long>(CURLAUTH_ANY));
		if (mOptions.proxyUseDefaultCredentials) {
			// Empty user and password select the logged-on user with SSPI.
			curl_easy_setopt(curl, CURLOPT_PROXYUSERPWD, ":");
		} else if (!mOptions.proxyUsername.empty()) {
			curl_easy_setopt(curl, CURLOPT_PROXYUSERNAME, mOptions.proxyUsername.c_str());
			curl_easy_setopt(curl, CURLOPT_PROXYPASSWORD, mOptions.proxyPassword.c_str());
		}
	}

	curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS, mOptions.connectTimeoutMs);
	curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
	curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, error);
	curl_easy_setopt(curl, CURLOPT_NOPROGRESS, 0L);
	curl_easy_setopt(curl, CURLOPT_XFERINFOFUNCTION, onCurlProgress);
	curl_easy_setopt(curl, CURLOPT_XFERINFODATA, &mStop);
	if (mOptions.verbose && mOptions.log) {
		curl_easy_setopt(curl, CURLOPT_VERBOSE, 1L);
		curl_easy_setopt(curl, CURLOPT_DEBUGFUNCTION, onCurlDebug);
		curl_easy_setopt(curl, CURLOPT_DEBUGDATA, &debug);
	}

	curl_socket_t upstream = CURL_SOCKET_BAD;
	CURLcode rc = curl_easy_perform(curl);
	if (rc == CURLE_OK)
		rc = curl_easy_getinfo(curl, CURLINFO_ACTIVESOCKET, &upstream);

	if (rc != CURLE_OK || upstream == CURL_SOCKET_BAD) {
		log("upstream connect to " + target + " failed: " +
		    (error[0] ? error : curl_easy_strerror(rc)));
	} else {
		log("upstream TLS connection to " + target + " established" +
		    (mOptions.proxy.empty() ? "" : " via proxy"));

		// One buffer per direction. A side is read only while the buffer
		// towards the other side is empty, which gives natural backpressure.
		char toUpstream[16384], toLocal[16384];
		size_t toUpstreamLen = 0, toUpstreamOff = 0, toLocalLen = 0, toLocalOff = 0;
		bool localClosed = false, upstreamClosed = false, failed = false;
		// libcurl may hold decrypted bytes that the socket no longer signals,
		// so keep calling curl_easy_recv until it reports CURLE_AGAIN.
		bool upstreamDrained = false;

		while (!mStop && !failed) {
			// After one side closes, flush what it sent, then finish.
			if ((localClosed && toUpstreamLen == 0) || (upstreamClosed && toLocalLen == 0))
				break;

			const bool readLocal = !localClosed && toUpstreamLen == 0;
			const bool readUpstream = !upstreamClosed && toLocalLen == 0;

			PollFd fds[2] = {};
			// A closed side is left out by passing an invalid descriptor,
			// otherwise its hang-up would wake the loop continuously.
			fds[0].fd = localClosed ? CURL_SOCKET_BAD : local;
			fds[0].events = static_cast<short>((readLocal ? POLLIN : 0) | (toLocalLen ? POLLOUT : 0));
			fds[1].fd = upstreamClosed ? CURL_SOCKET_BAD : upstream;
			fds[1].events =
			    static_cast<short>((readUpstream ? POLLIN : 0) | (toUpstreamLen ? POLLOUT : 0));
			const int timeout = (readUpstream && !upstreamDrained) ? 0 : kPollIntervalMs;
			if (pollSockets(fds, 2, timeout) < 0 && !wouldBlock())
				break;

			if (readLocal && fds[0].revents) {
				const auto n = recv(local, toUpstream, static_cast<int>(sizeof(toUpstream)), 0);
				if (n > 0) {
					toUpstreamLen = static_cast<size_t>(n);
					toUpstreamOff = 0;
				} else if (n == 0) {
					localClosed = true;
				} else if (!wouldBlock()) {
					failed = true;
				}
			}

			if (toUpstreamLen > 0) {
				size_t sent = 0;
				rc = curl_easy_send(curl, toUpstream + toUpstreamOff, toUpstreamLen, &sent);
				if (rc == CURLE_OK) {
					toUpstreamOff += sent;
					toUpstreamLen -= sent;
				} else if (rc != CURLE_AGAIN) {
					log(std::string("upstream send failed: ") + curl_easy_strerror(rc));
					failed = true;
				}
			}

			if (readUpstream && (!upstreamDrained || fds[1].revents)) {
				size_t received = 0;
				rc = curl_easy_recv(curl, toLocal, sizeof(toLocal), &received);
				if (rc == CURLE_OK && received > 0) {
					toLocalLen = received;
					toLocalOff = 0;
					upstreamDrained = false;
				} else if (rc == CURLE_OK) {
					upstreamClosed = true;
				} else if (rc == CURLE_AGAIN) {
					upstreamDrained = true;
				} else {
					log(std::string("upstream receive failed: ") + curl_easy_strerror(rc));
					failed = true;
				}
			}

			if (toLocalLen > 0) {
				const auto n =
				    send(local, toLocal + toLocalOff, static_cast<int>(toLocalLen), kSendFlags);
				if (n > 0) {
					toLocalOff += static_cast<size_t>(n);
					toLocalLen -= static_cast<size_t>(n);
				} else if (!wouldBlock()) {
					failed = true;
				}
			}
		}
		log("connection to " + target + " closed" +
		    (upstreamClosed ? " by the server or proxy" : localClosed ? " by the ICE agent" : ""));
	}

	// Closing both ends is what tells each side the other is gone.
	curl_easy_cleanup(curl);
	closeSocket(local);
	self->done = true;
}
