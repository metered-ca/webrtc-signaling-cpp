#include "RealtimeClient.h"

#include <curl/curl.h>

#include <cstring>
#include <stdexcept>
#include <utility>

#ifdef _WIN32
#include <winsock2.h>
#else
#include <poll.h>
#endif

#if LIBCURL_VERSION_NUM < 0x075600
#error "RealtimeClient needs libcurl 7.86.0 or newer, built with WebSocket support."
#endif

using json = nlohmann::json;

namespace {

// The service's limit for one message.
const size_t kMaxMessageSize = 65536;
// A WebSocket ping this often keeps proxies from dropping an idle connection.
const auto kPingInterval = std::chrono::seconds(20);
const int kPollIntervalMs = 100;

void initLibrary() {
	static std::once_flag once;
	std::call_once(once, [] { curl_global_init(CURL_GLOBAL_DEFAULT); });
}

// Waits until the socket is readable (or writable), up to kPollIntervalMs.
void waitFor(curl_socket_t socket, bool writable) {
#ifdef _WIN32
	WSAPOLLFD fd{};
	fd.fd = socket;
	fd.events = static_cast<short>(writable ? POLLOUT : POLLIN);
	WSAPoll(&fd, 1, kPollIntervalMs);
#else
	pollfd fd{};
	fd.fd = socket;
	fd.events = static_cast<short>(writable ? POLLOUT : POLLIN);
	poll(&fd, 1, kPollIntervalMs);
#endif
}

struct DebugContext {
	const std::function<void(const std::string &)> *log;
};

// Forwards libcurl's informational text only. Headers are dropped on purpose:
// the request line carries the key, and the CONNECT request the proxy
// credentials.
int onCurlDebug(CURL *, curl_infotype type, char *data, size_t size, void *userdata) {
	if (type != CURLINFO_TEXT)
		return 0;
	std::string line(data, size);
	while (!line.empty() && (line.back() == '\n' || line.back() == '\r'))
		line.pop_back();
	(*static_cast<DebugContext *>(userdata)->log)("curl: " + line);
	return 0;
}

// Aborts a pending connect when the client is closed.
int onCurlProgress(void *userdata, curl_off_t, curl_off_t, curl_off_t, curl_off_t) {
	return static_cast<std::atomic<bool> *>(userdata)->load() ? 1 : 0;
}

} // namespace

bool RealtimeClient::supported() {
	initLibrary();
	const curl_version_info_data *info = curl_version_info(CURLVERSION_NOW);
	for (const char *const *protocol = info->protocols; protocol && *protocol; ++protocol)
		if (std::strcmp(*protocol, "wss") == 0)
			return true;
	return false;
}

RealtimeClient::RealtimeClient(Options options) : mOptions(std::move(options)) {}

RealtimeClient::~RealtimeClient() { close(); }

void RealtimeClient::log(const std::string &message) const {
	if (mOptions.log)
		mOptions.log(message);
}

void RealtimeClient::push(json frame) {
	std::lock_guard<std::mutex> lock(mQueueMutex);
	mFrames.push_back(std::move(frame));
	mQueueChanged.notify_all();
}

void RealtimeClient::open() {
	close();
	if (!supported())
		throw std::runtime_error(std::string("this libcurl has no WebSocket support: ") +
		                         curl_version());
	{
		std::lock_guard<std::mutex> lock(mQueueMutex);
		mFrames.clear();
	}
	// Which proxy authentication schemes work depends on how libcurl was built.
	if (!mVersionLogged) {
		mVersionLogged = true;
		const curl_version_info_data *info = curl_version_info(CURLVERSION_NOW);
		auto has = [info](int feature) { return (info->features & feature) ? "yes" : "no"; };
		log(std::string(curl_version()) + " | proxy auth support: NTLM " +
		    has(CURL_VERSION_NTLM) + ", Negotiate/Kerberos " + has(CURL_VERSION_SPNEGO) +
		    ", SSPI " + has(CURL_VERSION_SSPI));
	}

	mStop = false;
	mBroken = false;
	mThread = std::thread([this] { run(); });
}

void RealtimeClient::close() {
	mStop = true;
	if (mThread.joinable())
		mThread.join();
}

std::optional<json> RealtimeClient::next(std::chrono::milliseconds timeout) {
	std::unique_lock<std::mutex> lock(mQueueMutex);
	if (!mQueueChanged.wait_for(lock, timeout, [this] { return !mFrames.empty(); }))
		return std::nullopt;
	json frame = std::move(mFrames.front());
	mFrames.pop_front();
	return frame;
}

// One connection: connect (proxy CONNECT, TLS with certificate and hostname
// validation, WebSocket upgrade), then read frames until either side closes.
void RealtimeClient::run() {
	CURL *curl = curl_easy_init();
	char error[CURL_ERROR_SIZE] = "";
	DebugContext debug{&mOptions.log};

	char *escapedKey = curl_easy_escape(curl, mOptions.key.c_str(), 0);
	const std::string url = mOptions.url + "?key=" + (escapedKey ? escapedKey : "");
	curl_free(escapedKey);

	curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
	// Connect and upgrade only; frames are exchanged with curl_ws_send/recv.
	curl_easy_setopt(curl, CURLOPT_CONNECT_ONLY, 2L);
	curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 1L);
	curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 2L);
	if (!mOptions.caFile.empty())
		curl_easy_setopt(curl, CURLOPT_CAINFO, mOptions.caFile.c_str());

	// An empty string disables the proxy environment variables.
	curl_easy_setopt(curl, CURLOPT_PROXY, mOptions.proxy.c_str());
	if (!mOptions.proxy.empty()) {
		// An empty list makes libcurl use the proxy for every host, whatever
		// a NO_PROXY environment variable says.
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

	json closed = {{"type", "closed"}};
	curl_socket_t socket = CURL_SOCKET_BAD;
	CURLcode rc = curl_easy_perform(curl);
	if (rc == CURLE_OK)
		rc = curl_easy_getinfo(curl, CURLINFO_ACTIVESOCKET, &socket);

	if (rc != CURLE_OK || socket == CURL_SOCKET_BAD) {
		// Tell a refusal by the proxy (407) from one by the service (401).
		long status = 0, proxyStatus = 0;
		curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
		curl_easy_getinfo(curl, CURLINFO_HTTP_CONNECTCODE, &proxyStatus);
		closed["reason"] = error[0] ? error : curl_easy_strerror(rc);
		if (proxyStatus >= 400)
			closed["proxyStatus"] = proxyStatus;
		else if (status >= 400)
			closed["status"] = status;
	} else {
		{
			std::lock_guard<std::mutex> lock(mCurlMutex);
			mCurl = curl;
		}
		std::string message; // one text message, possibly from several frames
		bool inBinary = false; // between the fragments of a binary message
		auto lastPing = std::chrono::steady_clock::now();
		bool open = true;

		while (open && !mStop && !mBroken) {
			waitFor(socket, false);

			std::lock_guard<std::mutex> lock(mCurlMutex);
			// libcurl may hold bytes the socket no longer signals, so read
			// until it reports CURLE_AGAIN.
			while (open) {
				char buffer[8192];
				size_t received = 0;
				const struct curl_ws_frame *meta = nullptr;
				rc = curl_ws_recv(curl, buffer, sizeof(buffer), &received, &meta);
				if (rc == CURLE_AGAIN)
					break;
				if (rc != CURLE_OK || !meta) {
					closed["reason"] = rc == CURLE_GOT_NOTHING
					                       ? "connection closed"
					                       : (error[0] ? error : curl_easy_strerror(rc));
					open = false;
				} else if (meta->flags & CURLWS_CLOSE) {
					// The payload starts with the close code, in network order.
					if (received >= 2)
						closed["code"] = (static_cast<unsigned char>(buffer[0]) << 8) |
						                 static_cast<unsigned char>(buffer[1]);
					closed["reason"] = "closed by the service";
					open = false;
				} else if (meta->flags & (CURLWS_PING | CURLWS_PONG)) {
					// Pings are answered by libcurl; pongs need no action.
				} else {
					// A data frame. The service sends text; binary is skipped.
					// A continuation frame may carry no type bit, depending
					// on the libcurl version, so the type is remembered from
					// the first fragment.
					const bool last = meta->bytesleft == 0 && !(meta->flags & CURLWS_CONT);
					if ((meta->flags & CURLWS_BINARY) || (inBinary && !(meta->flags & CURLWS_TEXT))) {
						inBinary = !last;
					} else {
						message.append(buffer, received);
						if (message.size() > kMaxMessageSize) {
							closed["reason"] = "message larger than 64 KB";
							open = false;
						} else if (last) {
							json frame = json::parse(message, nullptr, false);
							message.clear();
							if (frame.is_object() && frame.contains("type"))
								push(std::move(frame));
						}
					}
				}
			}

			if (open && std::chrono::steady_clock::now() - lastPing > kPingInterval) {
				size_t sent = 0;
				curl_ws_send(curl, "", 0, &sent, 0, CURLWS_PING);
				lastPing = std::chrono::steady_clock::now();
			}
		}

		std::lock_guard<std::mutex> lock(mCurlMutex);
		if (mBroken)
			closed["reason"] = "a message could not be sent";
		else if (mStop) {
			size_t sent = 0;
			curl_ws_send(curl, "", 0, &sent, 0, CURLWS_CLOSE); // best effort
		}
		mCurl = nullptr;
	}

	curl_easy_cleanup(curl);
	if (!mStop)
		push(std::move(closed));
}

bool RealtimeClient::sendFrame(const json &frame) {
	json numbered = frame;
	// requestId is echoed on the matching "ack" or "error" frame.
	numbered["requestId"] = frame.value("type", "") + "-" + std::to_string(++mNextRequest);
	const std::string text = numbered.dump();

	std::lock_guard<std::mutex> lock(mCurlMutex);
	CURL *curl = static_cast<CURL *>(mCurl);
	if (!curl)
		return false;
	curl_socket_t socket = CURL_SOCKET_BAD;
	curl_easy_getinfo(curl, CURLINFO_ACTIVESOCKET, &socket);

	// libcurl may take the frame in pieces; give it the rest until it is done.
	size_t offset = 0;
	for (int attempts = 0; offset < text.size() && attempts < 100; ++attempts) {
		size_t sent = 0;
		const CURLcode rc =
		    curl_ws_send(curl, text.data() + offset, text.size() - offset, &sent, 0, CURLWS_TEXT);
		offset += sent;
		if (rc == CURLE_AGAIN)
			waitFor(socket, true);
		else if (rc != CURLE_OK) {
			log(std::string("WebSocket send failed: ") + curl_easy_strerror(rc));
			break;
		}
	}
	if (offset == text.size())
		return true;
	// Part of the frame may be on the wire, so nothing more can be sent on
	// this connection. End it; the reader queues a "closed" frame.
	mBroken = true;
	return false;
}

bool RealtimeClient::subscribe(const std::string &channel) {
	return sendFrame({{"type", "subscribe"}, {"channel", channel}});
}

bool RealtimeClient::sendTo(const std::string &peerId, const json &data) {
	return sendFrame({{"type", "send"}, {"to", peerId}, {"data", data}});
}

std::optional<TurnServerInfo> turnServerFromWelcome(const json &welcome) {
	const auto metadata = welcome.find("metadata");
	if (metadata == welcome.end() || !metadata->is_object())
		return std::nullopt;
	const auto servers = metadata->find("iceServers");
	if (servers == metadata->end() || !servers->is_array())
		return std::nullopt;

	for (const auto &server : *servers) {
		if (!server.is_object() || !server.value("username", json()).is_string() ||
		    !server.value("credential", json()).is_string())
			continue;
		// "urls" is a string or an array of strings.
		json urls = server.value("urls", json::array());
		if (urls.is_string())
			urls = json::array({urls});
		if (!urls.is_array())
			continue;
		for (const auto &entry : urls) {
			if (!entry.is_string())
				continue;
			// turn:host:port?transport=tcp  or  turns:host:port
			const std::string url = entry.get<std::string>();
			const size_t scheme = url.find(':');
			if (scheme == std::string::npos)
				continue;
			const std::string name = url.substr(0, scheme);
			if (name != "turn" && name != "turns")
				continue;
			const std::string host =
			    url.substr(scheme + 1, url.find_first_of(":?", scheme + 1) - scheme - 1);
			if (host.empty())
				continue;
			return TurnServerInfo{host, server["username"].get<std::string>(),
			                      server["credential"].get<std::string>()};
		}
	}
	return std::nullopt;
}
