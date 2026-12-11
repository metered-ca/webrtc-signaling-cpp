// Option handling for the demo: each setting can be given as
// "--proxy-url value" on the command line or as PROXY_URL in the environment.
// Prefer the environment for keys and passwords, since command lines are
// visible to other processes.
#pragma once

#include "RealtimeClient.h"
#include "TurnTlsTunnel.h"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <iostream>
#include <string>

inline std::string option(int argc, char **argv, const std::string &name,
                          const std::string &fallback = "") {
	for (int i = 1; i + 1 < argc; ++i)
		if (argv[i] == "--" + name)
			return argv[i + 1];

	std::string env = name; // "proxy-url" -> "PROXY_URL"
	std::transform(env.begin(), env.end(), env.begin(), [](unsigned char c) {
		return c == '-' ? '_' : static_cast<char>(std::toupper(c));
	});
	const char *value = std::getenv(env.c_str());
	return value && *value ? value : fallback;
}

// The signalling WebSocket and the TURN tunnel share the proxy settings.
inline RealtimeClient::Options realtimeOptions(int argc, char **argv) {
	RealtimeClient::Options options;
	options.url = option(argc, argv, "realtime-url", options.url);
	options.key = option(argc, argv, "realtime-key");
	options.proxy = option(argc, argv, "proxy-url");
	options.proxyUsername = option(argc, argv, "proxy-username");
	options.proxyPassword = option(argc, argv, "proxy-password");
	options.proxyUseDefaultCredentials = option(argc, argv, "proxy-sso") == "1";
	options.caFile = option(argc, argv, "ca-file");
	options.verbose = option(argc, argv, "verbose") == "1";
	options.log = [](const std::string &message) {
		std::cout << "[signalling] " + message + "\n" << std::flush;
	};
	return options;
}

inline TurnTlsTunnel::Options tunnelOptions(int argc, char **argv) {
	TurnTlsTunnel::Options options;
	options.host = option(argc, argv, "turn-host", "global.relay.metered.ca");
	options.proxy = option(argc, argv, "proxy-url");
	options.proxyUsername = option(argc, argv, "proxy-username");
	options.proxyPassword = option(argc, argv, "proxy-password");
	options.proxyUseDefaultCredentials = option(argc, argv, "proxy-sso") == "1";
	options.caFile = option(argc, argv, "ca-file");
	options.verbose = option(argc, argv, "verbose") == "1";
	options.log = [](const std::string &message) {
		std::cout << "[tunnel] " + message + "\n" << std::flush;
	};
	return options;
}
