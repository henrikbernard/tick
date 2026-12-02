# tick Plugin for ChatGPT & OpenAI Codex

Supports all three OpenAI integration modes:
1. **ChatGPT Remote MCP Connector (Recommended)** — Streamable HTTP MCP (`/mcp`)
2. **Custom GPT Actions** — OpenAPI 3.1 schema (`openapi.json` + `/api/v1/*`)
3. **OpenAI Codex CLI** — Local stdio MCP (`codex_config.toml`)

## 1. Start the tick Streamable HTTP MCP Server
```bash
export TICK_MCP_AUTH_TOKEN="replace-with-strong-random-token"
tick mcp \
  --transport http \
  --host 127.0.0.1 \
  --port 8765 \
  --snapshot ohio=./ohio-discovery/snapshot.json
```
Expose securely over HTTPS via a reverse proxy or tunnel (e.g., Cloudflare Tunnel, ngrok, or internal gateway), then pass `--public-url https://your-host.example.com` so `/openapi.json` advertises the public HTTPS origin.

## 2. Connect in ChatGPT (Remote MCP Connector)
1. Open **ChatGPT → Settings → Connectors / Apps → Create custom connector**.
2. Set **MCP Server URL** to `http://127.0.0.1:8765/mcp` (replace with your HTTPS URL).
3. Configure **Authentication → Bearer Token** matching `TICK_MCP_AUTH_TOKEN`.
4. Paste `gpt_instructions.md` into your ChatGPT Project or Custom Instructions.

## 3. Connect via Custom GPT Actions (OpenAPI 3.1)
1. In **My GPTs → Create a GPT → Configure → Actions → Create new action**.
2. Import `openapi.json` (or import from URL `http://127.0.0.1:8765/openapi.json`).
3. Set **Authentication → API Key → Bearer** matching `TICK_MCP_AUTH_TOKEN`.
4. Paste `gpt_instructions.md` into the GPT's **Instructions**.

## 4. Connect in OpenAI Codex CLI (Local Stdio)
Append `codex_config.toml` to `~/.codex/config.toml` (no HTTP server required).
