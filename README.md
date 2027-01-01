# mekugi-mcp

Connect Gemini Web to a running [Mekugi](https://github.com/mekugi-harness/mekugi)
turn. One Google Connected App gives Gemini access to the project, tools
and MCP servers enabled for that turn. Approvals and execution stay in
Mekugi. No downstream MCP server needs its own Google connection.

**Local tools require an active turn with Mekugi context on.** A chat
opened directly in Gemini cannot run commands. The gateway cannot choose
a machine, start a workspace or execute JavaScript on its own.

## Setup

Use a Mekugi build that supports `--turn-bridge-listen`, a private
Tailscale route from the gateway to that host, and an HTTPS origin for
the public MCP endpoint. The Compose example uses Cloudflare Tunnel.

Upgrade the gateway and bridge together. The gateway starts only if
the bridge advertises exactly `exec` and `wait` at `/tool-specs`.

### 1. Start the private bridge

Run the matching `mekugi-app-server` binary on the execution host, under
the same user as the native server. They must share access to the same
`/tmp` directory. Set `MEKUGI_TURN_BRIDGE_TOKEN` in the bridge service's
private environment to a dedicated random secret, e.g. 32 random bytes
encoded as hex. Do not reuse OAuth keys or pass it to child tools.

```sh
mekugi-app-server --turn-bridge-listen "$TAILSCALE_IP:8765"
```

Allow only the gateway to reach that port. Never publish this listener.
Use the private IP, not a wildcard. Verify that the gateway container can
reach this address through Tailscale.

### 2. Start the public gateway

1. Create a **Web application** OAuth client in Google Cloud. Add
   `https://<your-domain>/auth/callback` as an authorized redirect URI.
2. Create a Cloudflare tunnel. Route the public hostname to
   `http://mcp:8000`.
3. Copy [the environment template](.env.example) to `.env`. Set the
   public `BASE_URL`, Google credentials, `ALLOWED_EMAILS`, tunnel token
   and a random `JWT_SIGNING_KEY`. Set `MEKUGI_TURN_BRIDGE_URL` to the
   private origin, e.g. `http://100.64.0.1:8765`, and set the same
   `MEKUGI_TURN_BRIDGE_TOKEN` as on the bridge. Keep this file private.

```sh
docker compose pull
docker compose up -d
docker compose ps
```

The gateway loads the native tool catalog at startup. A healthy
`GET https://<your-domain>/health` returns `{"status":"ok"}`. This confirms
the private connection, not that a turn is running. Keep the signing and
storage keys stable and back up the `oauth_data` volume across upgrades.

### 3. Connect Gemini Web

In **Settings → Connected Apps → Custom apps**, add
`https://<your-domain>/mcp` as **Mekugi Devbox**. Authorize an account on
the allowlist. For an existing connection, keep its name, URL and OAuth
configuration. Never give Google the private address or bridge token.

Start a Gemini turn in Mekugi. Ask it to run `pwd` and check that the
command appears in the thread and returns the selected project directory.
For a configured MCP server, ask Gemini to discover the tool in
`ALL_TOOLS` and invoke it through `tools`. Check any approval in Mekugi.

## Operations

- `exec` sends JavaScript with the current turn's receipt pragma.
- `wait` resumes or stops a yielded cell using its full ID and that
  turn's ticket. The default and maximum yield are 20 seconds.
  Keep waiting on the returned ID during a pending approval.
- Inside `exec`, use `tools.wait_for({session_ids: [id]})` for commands.
  Add `after` or `at` for a deadline. Omit IDs and pass a time for an
  independent one-shot reminder on a saved main thread.

The public endpoint uses Streamable HTTP. Use distinct JSON-RPC IDs for
new calls. Reuse an ID only for the same request in the same session.
A proxy that creates new connections and renumbers calls must preserve
the original operation ID as a nonempty string or integer. For example,
forward `"_meta": {"io.mekugi/request-id": 42}` unchanged on retries,
even across new upstream connections. IDs must be unique per turn.
If the proxy restarts its counter, use a stable UUID per operation.
A lost reply does not mean a command failed. Check the thread before
resubmitting.

When upgrading from the cluster service, keep the previous image and
configuration available until a real turn succeeds. Replace the gateway
and restart it after catalog changes. Retire old executors and relays
only after checking the public connection. Machine selection, sandbox
discovery and standalone execution are no longer supported.

## Development

With [uv](https://docs.astral.sh/uv/) and Python 3.12 or newer:

```sh
uv run --locked ruff check
uv run --locked ruff format --check
uv run --locked pytest -q
```

The tests drive FastMCP, including authorization and Streamable HTTP,
with a test double for the private bridge. Tool schemas, ticket checks,
cell ownership, time limits and execution live in Mekugi.
