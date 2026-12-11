# WebRTC signalling in native C++ with Metered Realtime Messaging

Two native C++ applications set up a WebRTC data channel **without a
signalling server of your own**. They meet on a
[Metered Realtime Messaging](https://www.metered.ca/docs/realtime-messaging/)
channel, exchange the SDP offer, the answer and the ICE candidates over it,
and receive their [Metered TURN](https://www.metered.ca/stun-turn) credential
from it too. One publishable key is all the application needs.

The signalling connection is a WebSocket made by libcurl, so it works through
an **HTTP proxy that requires authentication**, validates the service's
certificate, and uses the Windows certificate store on Windows. The data
channel itself is relayed by Metered TURN over TLS on port 443.


| File | What it is |
|------|------------|
| `RealtimeClient.h`, `RealtimeClient.cpp` | The reusable part. A Realtime Messaging client on libcurl's WebSocket support. Copy these two files into your project. |
| `main.cpp` | `realtime-signalling-demo`: a host and a joiner connect [libdatachannel](https://github.com/paullouisageneau/libdatachannel) peer connections through it and exchange datagrams. |
| `TurnTlsTunnel.h`, `TurnTlsTunnel.cpp` | TURN over TLS for libnice-based WebRTC stacks: carries the TURN connection inside TLS on port 443, through the same proxy. |
| `tests/realtime_client_test.cpp` | Tests for the client against a local stand-in for the service and a local authenticating proxy. |

## How it works

```
 host                          Realtime Messaging                         joiner
   │  connect ?key=pk_live_…   (wss://rms.metered.ca/v1)        connect      │
   │ ◄──────── welcome: peerId, TURN credential ──────────────────────────► │
   │  subscribe "session-<code>"                    subscribe (same code)    │
   │                             presence: the host's peerId ──────────────► │
   │  direct ◄──────────────────────────────────────── offer ← send          │
   │  send → answer ───────────────────────────────────────────► direct      │
   │  send ⇄ ICE candidates ⇄ send                                           │
   │                                                                         │
   └──────── data channel, relayed by Metered TURN over TLS 443 ─────────────┘
```

1. Each peer connects to `wss://rms.metered.ca/v1` with the publishable key.
   The first message, `welcome`, carries the peer's `peerId` and a TURN
   username and credential.
2. The host creates a session: a channel named after a long random code. It
   subscribes and waits.
3. The joiner subscribes to the same channel. The service tells it who is
   already there (presence), which gives it the host's `peerId`.
4. The joiner sends its offer to that `peerId` as a direct message. The host
   answers the same way, and both send their ICE candidates.
5. The data channel connects through Metered TURN, and the signalling
   connection is no longer needed.

## Create a key

In the Metered dashboard, open **Realtime Messaging → API Keys → Create key**
and choose **Publishable**. On the key:

- Tick **Subscribe**, **Presence** and **Send**. **Send is off by default**,
  and it is what carries the offer, the answer and the candidates.
- Let **Channel access** cover the session channels, `session-*`.
- Leave **Auto-inject TURN** on. The service then gives each peer a Metered
  TURN credential when it connects.

A publishable key (`pk_live_…`) is meant to ship inside a client application.

## Run it

Start the host. It prints a session code:

```text
> set REALTIME_KEY=pk_live_...
> realtime-signalling-demo host
Session code: 5f0c9a3e7b1d42688e2a6c4f90d3b7a1
Start the other peer with: realtime-signalling-demo join --session 5f0c9a3e7b1d42688e2a6c4f90d3b7a1
host: connecting to Realtime Messaging
host: connected as peer_pk_...
host: TURN credential received from Realtime Messaging
Tunnel listening on 127.0.0.1:59415 for global.relay.metered.ca
host: offer received from peer_pk_...
host selected pair:
  local:  a=candidate:... typ relay ...
  remote: a=candidate:... typ relay ...
OK: echoed 10 datagrams back through the relay
```

Start the joiner with that code, on the same or another machine:

```text
> set REALTIME_KEY=pk_live_...
> realtime-signalling-demo join --session 5f0c9a3e7b1d42688e2a6c4f90d3b7a1
joiner: connecting to Realtime Messaging
joiner: connected as peer_pk_...
joiner: TURN credential received from Realtime Messaging
Tunnel listening on 127.0.0.1:59421 for global.relay.metered.ca
joiner: found peer peer_pk_..., sending an offer
joiner: answer received
...
OK: 10/10 datagrams echoed through the relay
```

Every setting can be an environment variable or a command-line option
(`PROXY_URL` or `--proxy-url`). Prefer environment variables for the key and
for passwords.

| Variable | Meaning | Default |
|----------|---------|---------|
| `REALTIME_KEY` | Publishable key (`pk_live_…`) | |
| `SESSION` | Session code, for `join` (and optionally for `host`) | `host` creates one |
| `TIMEOUT` | Seconds to wait for the other peer | `300` |
| `PROXY_URL` | Proxy URL, e.g. `http://proxy.corp.example:8080` | none (direct) |
| `PROXY_USERNAME`, `PROXY_PASSWORD` | Proxy credentials | |
| `PROXY_SSO` | `1` = authenticate to the proxy as the logged-on Windows user | `0` |
| `CA_FILE` | PEM file of trusted CAs | libcurl default |
| `REALTIME_URL` | Service URL | `wss://rms.metered.ca/v1` |
| `TURN_HOST` | TURN hostname, to use one region (e.g. `jp.relay.metered.ca`) | from the welcome, else `global.relay.metered.ca` |
| `TURN_USERNAME`, `TURN_CREDENTIAL` | TURN credential, used only when the welcome carries none (Auto-inject TURN off) | from the welcome |
| `VERBOSE` | `1` = log proxy and TLS handshake details | `0` |

## Sessions

The session code is what grants access to a session: any peer that has the
publishable key and the code can join it. Use a long random code, as the demo
does (128 bits), and share it only with the peers you invite.

## Using RealtimeClient in your application

```cpp
#include "RealtimeClient.h"

RealtimeClient::Options options;
options.key = "pk_live_...";
// options.proxy = "http://proxy.corp.example:8080";
// options.proxyUsername = "..."; options.proxyPassword = "...";

RealtimeClient client(options);
client.open();

// One thread reads the frames. `sessionCode` is your session's code.
while (auto frame = client.next(std::chrono::seconds(30))) {
    const std::string type = frame->value("type", "");
    if (type == "welcome") {
        // (*frame)["peerId"] is this peer; metadata.iceServers has the TURN credential.
        client.subscribe("session-" + sessionCode);
    } else if (type == "presence") {
        // (*frame)["joined"] and ["left"] list peers as {"peerId": ...}.
    } else if (type == "direct") {
        // (*frame)["from"] is the sender's peerId, (*frame)["data"] what it sent.
    } else if (type == "closed") {
        break; // call open() again to reconnect
    }
}
```

To send, call `sendTo` with the other peer's `peerId`, from any thread, for
example from libdatachannel's `onLocalDescription` callback:

```cpp
client.sendTo(remotePeerId, {{"kind", "offer"}, {"sdp", sdp}});
```

Things to know:

- **Messages.** The demo sends `{"kind":"offer"|"answer","sdp":…}` and
  `{"kind":"ice","candidate":{"candidate":…,"sdpMid":…}}`. The layout is the
  application's choice; the service does not look inside.
- **Peer IDs.** With a publishable key the service gives each connection a
  new random `peerId`. Put any identity your application needs in the
  messages themselves.
- **Reconnecting.** The service does not remember subscriptions across
  connections. The demo reconnects with backoff and subscribes again while it
  waits for the other peer. A `closed` frame carries the WebSocket close
  code, or the HTTP status from the service (`status`) or the proxy
  (`proxyStatus`), when there is one. The demo uses them to stop instead of
  retrying when the key or the proxy login is refused.
- **Frames are JSON.** The full wire protocol is in the
  [Realtime Messaging protocol reference](https://www.metered.ca/docs/realtime-messaging/).

## Proxies

Set `PROXY_URL` (`Options::proxy`). Both the signalling WebSocket and the TURN
connection then go through the proxy with `CONNECT`, by hostname, with TLS to
Metered inside, so the proxy sees the destination hostname and encrypted
traffic only.

| Proxy authentication | What to set | Requirement |
|----------------------|-------------|-------------|
| None | `PROXY_URL` | |
| Basic, Digest | `PROXY_URL`, `PROXY_USERNAME`, `PROXY_PASSWORD` | |
| Negotiate (Kerberos) with an explicit account | `PROXY_URL`, `PROXY_USERNAME` (`DOMAIN\user`), `PROXY_PASSWORD` | libcurl with SSPI (Windows) or GSS-API |
| Negotiate (Kerberos) as the logged-on Windows user | `PROXY_URL`, `PROXY_SSO=1` | libcurl with SSPI |
| NTLM, either way | as for Negotiate | libcurl built with NTLM support |

Basic authentication is the scheme we have run. The Negotiate and NTLM rows
describe what libcurl provides; we have not tested them, because that needs a
proxy and a domain that require them.

- **A configured proxy is always used.** The proxy environment variables
  (`HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY` and so on) are ignored: with a proxy
  set every connection goes through it, and with none set the connections are
  direct.
- **Use the proxy's hostname, not its IP address.** Kerberos needs the name
  to find the proxy's service ticket.
- **NTLM needs a libcurl built for it** (`-DCURL_ENABLE_NTLM=ON` in libcurl's
  CMake build). The first `[signalling]` log line shows the libcurl version
  and which of NTLM, Negotiate/Kerberos and SSPI it supports.
- With Basic authentication over an `http://` proxy URL the proxy password is
  sent unencrypted to the proxy, as with any HTTP client.
- **TLS-inspecting proxies.** A proxy that decrypts TLS presents its own
  certificate, so the connections are refused unless your organisation's root
  CA is trusted (it normally is in the Windows certificate store, which a
  Schannel libcurl uses; otherwise set `CA_FILE`).

## Building

Requirements:

- A C++17 compiler and CMake 3.16 or newer.
- **libcurl built with WebSocket support**, plus TLS. `curl --version` lists
  `wss` under "Protocols" when it has it. CMake requires it and the program
  checks it again when it starts. We tested with libcurl 8.16.0 and 8.23.0;
  the WebSocket functions used here exist from 7.86.0, but older versions
  than those two are untested.
- [nlohmann/json](https://github.com/nlohmann/json).
- For the demo only: libdatachannel **built with `-DUSE_NICE=ON`** (the
  libnice backend, which the TURN-over-TLS tunnel is for).

### Windows x64, Visual Studio 2022

Install the libraries with vcpkg. WebSocket support is an optional feature of
its `curl` package; on Windows the package uses Schannel (Windows certificate
store) and SSPI (Negotiate/Kerberos proxy authentication):

```bat
vcpkg install "curl[websockets]:x64-windows" nlohmann-json:x64-windows
```

The vcpkg `libdatachannel` port is built with libjuice, not libnice, so use
your own libdatachannel build made with `-DUSE_NICE=ON` and pass its install
prefix:

```bat
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 ^
  -DCMAKE_TOOLCHAIN_FILE=%VCPKG_ROOT%\scripts\buildsystems\vcpkg.cmake ^
  -DCMAKE_PREFIX_PATH=C:\path\to\libdatachannel-install
cmake --build build --config Release
```

To build only the client library, add `-DBUILD_DEMO=OFF`.

### macOS and Linux

```bash
cmake -S . -B build -DCMAKE_PREFIX_PATH="/path/to/libdatachannel-install"
cmake --build build
```

The libcurl that ships with macOS has no WebSocket support. Install a current
one (`brew install curl nlohmann-json`) and add its prefix, for example
`-DCMAKE_PREFIX_PATH="/opt/homebrew/opt/curl;/opt/homebrew;/path/to/libdatachannel-install"`.

## Tests

The client tests need a POSIX system and a libdatachannel built with WebSocket
support, which they use as the stand-in service:

```bash
cmake -S . -B build -DBUILD_DEMO=OFF -DBUILD_CLIENT_TESTS=ON -DCMAKE_PREFIX_PATH=...
cmake --build build && ./build/realtime-client-test
```

They cover reading the TURN credential from the welcome, presence in both
join orders, direct messages, an unknown peer, a failed connection,
reconnecting, connecting through a proxy that requires authentication, a
wrong proxy password, and that proxy selection does not depend on the proxy
environment variables (`NO_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and so on).

## Licence

MIT, see [LICENSE](LICENSE). The libraries this code links against have their
own licences, which apply when you ship them: libcurl (curl licence),
nlohmann/json (MIT), libdatachannel (MPL-2.0) and libnice (LGPL-2.1 or
MPL-1.1).

## Tested configuration

Run end to end against the live service: two processes, signalling over
Realtime Messaging with a publishable key, TURN credential taken from the
welcome, and the data channel relayed over TLS on port 443. This was done
with both processes on one machine, and with one on Windows and the other on
macOS, in both directions. It was also done with the signalling WebSocket and
the TURN connection both going through an HTTP proxy with Basic
authentication.

- **Windows 11 x64**, Visual Studio 2022 Build Tools (MSVC 19.44), libcurl
  8.23.0 from vcpkg with the `websockets` feature (Schannel, SSPI),
  libdatachannel 0.24.6 built with `USE_NICE=ON`, libnice 0.1.23.
- **macOS**, Apple clang, Homebrew libcurl 8.16.0, libdatachannel 0.24.6 with
  `USE_NICE=ON`, libnice 0.1.23. The client tests run here.

Not tested: Linux, and Negotiate/Kerberos and NTLM proxy authentication
(including single sign-on as the logged-on user), because they need a proxy
and a domain that require them.