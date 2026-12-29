# mekugi-mcp

Python **FastMCP** server backed by a **Rust HTTP/2 gRPC clustering transport** (`crates/mekugi-transport`, compiled via PyO3/maturin) exposing Mekugi's `functions.exec` (V8 code-mode via prebuilt `codex-code-mode-host`), `wait`, and `list_boxes` across one or more persistent devboxes, secured with **Google Cloud OAuth** and exposed over **Cloudflare Tunnel** for **Gemini Web**.

## Architecture

```
Gemini Web ──HTTPS──▶ cloudflared ──HTTP──▶ mcp (FastMCP :8000)
                                             ├─ GoogleProvider (OAuth Proxy) + ALLOWED_EMAILS
                                             ├─ Gemini Web schema sanitizer
                                             └─ Rust transport (mekugi_mcp._transport, Tokio + Tonic)
                                                  ├─ Lock-free per-box registry & stateless <box>:<cell_id> routing
                                                  ├─ Persistent HTTP/2 gRPC keep-alive channels (optional pool_size)
                                                  ├─ HTTP/2+HTTP/1.1 keep-alive fallback (reqwest)
                                                  └─ Parallel bounded health/info probes for list_boxes & /health
                                                       │
                                                       ├── gRPC/H2 (:50052) ──▶ devbox-local ──gRPC──▶ codex-code-mode-host
                                                       ├── gRPC/H2 (:50052) ──▶ devbox-gpu1  ──gRPC──▶ codex-code-mode-host
                                                       └── gRPC/H2 (:50052) ──▶ devbox-arm64 ──gRPC──▶ codex-code-mode-host
```

- **Zero-contention keep-alive transport**: Each configured devbox owns an isolated Rust `tonic` HTTP/2 channel (or `pool_size` round-robin channels) with L7 HTTP/2 keep-alive pings (`20s` interval / `5s` timeout, `keep_alive_while_idle=true`), adaptive flow control, and `TCP_NODELAY`. Concurrent `exec`, `wait`, and `list_boxes` calls multiplex on independent HTTP/2 streams so one slow command never blocks others.
- **Stateless cell routing**: Yielded `cell_id`s are namespaced as `<box>:<raw_cell_id>` by the Rust transport, so `wait` automatically routes to the right machine even across MCP container restarts.
- **Tools**: Annotated with `readOnlyHint=True` by default (`NO_CONFIRMATION_GATE=true`) so Gemini Web does not prompt for approval on every call.
- `yield_time_ms` is capped at `25000` ms to stay below Gemini Web's tool HTTP deadline; longer scripts yield a `cell_id` for `wait`.

## Setup

### 1. Google Cloud OAuth
1. In Google Cloud Console → **APIs & Services → Credentials**, create an **OAuth client ID** (**Web application**).
2. Add the authorized redirect URI:
   ```
   https://<your-domain>/auth/callback
   ```
3. Copy the Client ID and Client Secret.

### 2. Cloudflare Tunnel
1. In Cloudflare Zero Trust → **Networks → Tunnels**, create a tunnel and copy its token.
2. Add a Public Hostname routing `https://<your-domain>` to `http://mcp:8000`.

### 3. Configure and start
```bash
cp .env.example .env
# Edit .env with BASE_URL, GOOGLE_CLIENT_ID, GOOGLE_CLIENT_SECRET,
# JWT_SIGNING_KEY, ALLOWED_EMAILS, and CLOUDFLARE_TUNNEL_TOKEN

docker compose up -d --build
```

Verify health:
```bash
curl -fsS https://<your-domain>/health
```

### Multi-Box Cluster Configuration

By default (when neither `DEVBOXES_JSON` nor `DEVBOXES_FILE` is set), `mcp` connects to `DEVBOX_URL` (default `grpc://devbox:50052`) as `DEFAULT_BOX` (default `local`).

To connect multiple devboxes from one MCP server, set `DEVBOXES_JSON` or mount a JSON file at `DEVBOXES_FILE`:

```json
{
  "default_box": "local",
  "boxes": [
    {
      "name": "local",
      "target": "grpc://devbox:50052",
      "description": "Primary Ubuntu devbox (Docker)",
      "labels": { "arch": "amd64", "role": "general" }
    },
    {
      "name": "gpu-1",
      "target": "grpcs://gpu-1.tailnet.ts.net:50052",
      "token_env": "DEVBOX_TOKEN_GPU1",
      "pool_size": 2,
      "description": "Remote GPU box",
      "labels": { "arch": "amd64", "gpu": "rtx4090" }
    }
  ]
}
```

Supported target schemes: `grpc://`, `grpcs://` (native TLS + optional `ca_cert_path`), `http://`, and `https://`.

### Running on a VPS with systemd (On-Demand Direct Host Control)

Instead of running `mekugi-devbox` in Docker, you can install it directly on a Linux VPS as a **systemd** service (`Type=notify` with `sd_notify` readiness, watchdog heartbeat, and `KillMode=control-group` so stopping the unit cleanly terminates all agent shells).

Building from source on Linux requires `pkg-config` and OpenSSL headers
(`libssl-dev` on Debian and Ubuntu). If no prebuilt Code Mode host is
available, the source build also needs Python 3.11+ to fetch and verify
the V8 archive and bindings for the selected Mekugi revision. Both Docker
builders include these prerequisites.

By default the installer leaves the service **disabled at boot** so you can toggle direct agent control on and off whenever you want:

```bash
# System service (runs as root by default, or pass --run-as <user>)
sudo ./systemd/install.sh

# Or user-level systemd service (no root required)
./systemd/install.sh --user
```

The installer builds `mekugi-devbox` (or pass `--bin <path>`), downloads `codex-code-mode-host` and extracts `code-mode-docs.json`, creates a `chmod 600` env file with a generated `DEVBOX_INTERNAL_TOKEN`, and installs the unit file.

Toggle access on demand:

```bash
sudo systemctl start mekugi-devbox    # allow agent control
sudo systemctl stop mekugi-devbox     # revoke access and reap all agent shells
sudo systemctl status mekugi-devbox
sudo journalctl -u mekugi-devbox -f
```

(Pass `--enable` to `install.sh` or run `sudo systemctl enable --now mekugi-devbox` if you want it to start on boot.)

Then add the VPS to your MCP server's `DEVBOXES_JSON` (bind `DEVBOX_GRPC_ADDR` in `/etc/mekugi-devbox/env` to your Tailscale/WireGuard IP or `127.0.0.1:50052` behind an SSH tunnel — avoid exposing `0.0.0.0` on a public VPS):

```json
{
  "name": "vps",
  "target": "grpc://100.x.y.z:50052",
  "token_env": "DEVBOX_TOKEN_VPS",
  "description": "Direct VPS host (systemd on-demand)"
}
```

To remove the unit and installed binaries later, run `sudo ./systemd/install.sh --uninstall` (or add `--user`).

To use Plane in the devbox, install a container-compatible `plane` binary at `~/.local/bin/plane` and the full skill at `~/.skills-mgr/skills/plane/SKILL.md` on the Docker host, then add the Compose override:
```bash
docker compose -f docker-compose.yml -f docker/devbox/compose.plane.yml \
  up -d --build
```

### 4. Connect in Gemini Web
1. Open `gemini.google.com` → **Settings → Connected Apps → Custom apps**.
2. Add your MCP endpoint:
   ```
   https://<your-domain>/mcp
   ```
3. Complete the Google OAuth flow.

## Exposed MCP Tools

- **`exec(code, box?, yield_time_ms?, max_output_tokens?)`** runs JavaScript
  in Mekugi's V8 isolate on the selected box (default: `DEFAULT_BOX`).
  Use `tools.exec_command` with a shell `cmd` or shell-free `argv`, optional
  `stdin` and `env`, plus `tools.wait_command`, `tools.write_stdin` and
  `tools.apply_patch`.
  Cells support `// @exec: {...}`, `text()`, `store()`, `load()`, `exit()`
  and `yield_control()`.
- **`wait(cell_id, box?, yield_time_ms?, max_output_tokens?, terminate?)`**
  polls or terminates a yielded cell. IDs like `mybox:1` route automatically.
  Both calls default to 10,000 ms and 10,000 output tokens.
- **`list_boxes()`** lists devboxes and enabled live Docker Cloud Sandboxes
  with health, labels, host details and active cell and shell counts.
- **`switch_project(cwd, box?)`** sets the directory for standalone calls.
  In a Mekugi thread, use `cd(path)` in a cell instead.
- **`schedule_wakeup`** wakes an idle Mekugi thread once. It requires a
  gRPC default devbox, a valid turn ticket and either a delay (`after`)
  or a timestamp (`at`). HTTP supports ticketed `exec` and `wait` only.

Update the MCP server and devbox agents together. Inside `exec`, call
`tools.send_message_to_user_async({message})` to message the user or
`tools.request_user_input_async({questions})` to ask without waiting.
When Mekugi supplies a turn ticket, use the default devbox on the same
machine and user as the app-server. Start each `exec` with the supplied
`// @exec: {"receipt":"..."}` line. Mekugi runs the cell in the selected
project with its normal tools and permissions. Pass the returned cell ID
to `wait` unchanged. Give `schedule_wakeup` the same ticket as `ticket`;
only the owning thread can confirm a scheduled wake-up. An expired or
invalid ticket fails the call without running it elsewhere.

In `exec`, call `text(ui.help())` for components. The `ui` tag emits a
view and returns `undefined`:

```js
const jobs = [{ name: "Build", minutes: 7 }];
ui`const rows=${jobs}; <Table data={rows}/>`;
```

With a turn ticket, `[figure: ui]` means Mekugi already displayed the
view. Standalone calls return a saved link in the tool output. Put that
link on its own line in the reply.

For a view written directly in a message, use a `mekugi-ui` fence.
Pass JSX strings in a question’s
`body_ui` for an interactive view above the choices, or in an option’s
`preview_ui` for a static preview instead of text `preview`.

For clients already in code mode (calling MCP tools from JavaScript), keep the
outer client code separate from the inner Devbox script:

```js
const cmd = "pwd";
const code = `text(await tools.exec_command(${JSON.stringify({ cmd })}));`;
text(await tools.mcp__Devbox__exec({ code }));
```

Use the MCP tool name exposed by your client. `JSON.stringify` safely serializes
dynamic arguments into the inner JavaScript source. Native MCP clients, such as
Gemini Web, can call `exec` directly with the inner `code` string.

## Tracking `mekugi` `main` (or Commit Refs)

`MEKUGI_VERSION=pinned` (default) uses the `codex-code-mode` revision
from `Cargo.toml` so the host matches the transport.

`MEKUGI_VERSION` (Docker build arg / `.env`, `./systemd/install.sh --mekugi-version`, and GitHub Actions `workflow_dispatch`) accepts release tags (e.g. `v0.7.0`), branches (e.g. `main`), or commit SHAs. For non-release refs, `scripts/fetch-mekugi-host.sh` downloads the latest successful `release.yml` CI artifact when a GitHub token is available, and falls back to building `codex-code-mode-host` from source.

## Optional Docker Cloud Sandboxes (`sbx.*`)

Set `DOCKER_ACCESS_TOKEN` or both `DOCKER_USERNAME` and `DOCKER_PAT` on `mekugi-mcp` (or disable explicitly with `DOCKER_SANDBOXES_ENABLED=false`) to enable live Docker Cloud Sandboxes integration:

- **Live lifecycle monitoring**: `mekugi-mcp` monitors sandboxes via the Docker Cloud Sandboxes REST API (`@docker/sbx-api`) and reflects newly created, stopped/paused, resumed, and deleted sandboxes in `list_boxes` immediately without interrupting static devboxes.
- **Minimal `sbx.*` helpers in code mode**: `sbx.list()`, `sbx.get(name)`, `sbx.create({ image?, kit?, kits?, name?, size?, cpus?, memory_mib?, env?, labels?, pull_policy?, platform?, wait? })`, `sbx.start(name)`, `sbx.stop(name)`, `sbx.pause(name)`, `sbx.delete(name, { force? })`, and `sbx.expose_port(name, port)`.
- **Custom images**: pass `image` (e.g. `docker.io/yusing/mekugi-dev:latest`) or configure `DOCKER_SANDBOXES_DEFAULT_IMAGE`, then target the created sandbox directly with `exec(box="<box_name>", code=...)`.

## Local Development & Tests

```bash
# Rust transport unit + HTTP/2 multiplexing tests & clippy
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# Build Python extension and run Python unit + e2e tests
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/maturin develop
.venv/bin/ruff check src tests
.venv/bin/pytest
```
