"""Tests for Streamable HTTP MCP transport, OpenAPI 3.1 REST bridge, and Claude/ChatGPT/Gemini plugins."""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import tomllib
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from tick import (
    DiscoveryConfig,
    TickMcpServer,
    __version__,
    discover_database,
    export_chatgpt_plugin,
    export_claude_plugin,
    export_gemini_plugin,
    export_plugins,
)
from tick.demo import create_demo_database
from tick.exporters import export_json


@pytest.fixture(scope="module")
def ecom_snapshot(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("tick_http_mcp")
    db = create_demo_database(base / "ecom.duckdb")
    res = discover_database(str(db), config=DiscoveryConfig(profile_mode="full", sample_size=500, redact_pii=False))
    return export_json(res, base / "snapshot.json")


def _http_req(
    url: str,
    method: str = "GET",
    body: dict | list | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req_headers = dict(headers or {})
    if data is not None:
        req_headers.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()


def test_streamable_http_mcp_and_chatgpt_rest_bridge(ecom_snapshot: Path):
    srv = TickMcpServer(allow_live_discovery=False, allow_raw_pii=False)
    srv.register_snapshot_file(ecom_snapshot, name="ecom")

    token = "top-secret-bearer-token"
    httpd = srv.create_http_server(
        host="127.0.0.1",
        port=0,
        auth_token=token,
        public_url="https://tick.example.com",
    )
    port = httpd.server_address[1]
    base = f"http://127.0.0.1:{port}"
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()

    try:
        auth = {"Authorization": f"Bearer {token}"}

        # 1. Health endpoint works without auth
        st, _, raw = _http_req(f"{base}/health")
        assert st == 200
        health = json.loads(raw)
        assert health["status"] == "ok"
        assert health["sources_loaded"] == 1
        assert health["pii_redaction_active"] is True

        # 2. OpenAPI 3.1 schema advertises public_url & BearerAuth
        st, _, raw = _http_req(f"{base}/openapi.json")
        assert st == 200
        spec = json.loads(raw)
        assert spec["openapi"] == "3.1.0"
        assert spec["servers"][0]["url"] == "https://tick.example.com"
        assert "BearerAuth" in spec["components"]["securitySchemes"]
        assert "/api/v1/tables/describe" in spec["paths"]

        # 3. Auth enforcement on /mcp and /api/v1/*
        st, hdrs, _ = _http_req(f"{base}/mcp", method="POST", body={"jsonrpc": "2.0", "id": 1, "method": "ping"})
        assert st == 401 and hdrs.get("www-authenticate") == "Bearer"

        st, _, _ = _http_req(
            f"{base}/mcp",
            method="POST",
            body={"jsonrpc": "2.0", "id": 1, "method": "ping"},
            headers={"Authorization": "Bearer wrong-token"},
        )
        assert st == 401

        st, _, _ = _http_req(f"{base}/api/v1/sources")
        assert st == 401

        # 4. CORS preflight for ChatGPT origin
        st, hdrs, _ = _http_req(f"{base}/mcp", method="OPTIONS", headers={"Origin": "https://chatgpt.com"})
        assert st == 204
        assert hdrs.get("access-control-allow-origin") == "https://chatgpt.com"
        assert "Mcp-Session-Id" in hdrs.get("access-control-expose-headers", "")

        # 5. GET /mcp -> 405 Method Not Allowed
        st, hdrs, _ = _http_req(f"{base}/mcp", method="GET", headers=auth)
        assert st == 405 and "POST" in hdrs.get("allow", "")

        # 6. Full MCP Streamable HTTP session lifecycle
        st, hdrs, raw = _http_req(
            f"{base}/mcp",
            method="POST",
            body={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}},
            headers=auth,
        )
        assert st == 200
        sid = hdrs.get("mcp-session-id")
        assert sid
        assert json.loads(raw)["result"]["protocolVersion"] == "2025-03-26"

        # Notification -> 202 Accepted with empty body
        st, _, raw = _http_req(
            f"{base}/mcp",
            method="POST",
            body={"jsonrpc": "2.0", "method": "notifications/initialized"},
            headers={**auth, "Mcp-Session-Id": sid},
        )
        assert st == 202 and raw == b""

        # Tool call over Streamable HTTP
        st, _, raw = _http_req(
            f"{base}/mcp",
            method="POST",
            body={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "list_tables", "arguments": {}}},
            headers={**auth, "Mcp-Session-Id": sid},
        )
        assert st == 200
        rpc_body = json.loads(raw)
        tbls = json.loads(rpc_body["result"]["content"][0]["text"])
        assert tbls["source"] == "ecom" and tbls["total_matched"] >= 3

        # Unknown session ID -> 404
        st, _, _ = _http_req(
            f"{base}/mcp",
            method="POST",
            body={"jsonrpc": "2.0", "id": 3, "method": "ping"},
            headers={**auth, "Mcp-Session-Id": "invalid-session"},
        )
        assert st == 404

        # Terminate session via DELETE /mcp -> subsequent use returns 404
        st, _, _ = _http_req(f"{base}/mcp", method="DELETE", headers={**auth, "Mcp-Session-Id": sid})
        assert st == 200
        st, _, _ = _http_req(
            f"{base}/mcp",
            method="POST",
            body={"jsonrpc": "2.0", "id": 4, "method": "ping"},
            headers={**auth, "Mcp-Session-Id": sid},
        )
        assert st == 404

        # 7. ChatGPT Custom GPT Actions REST routes + PII redaction
        st, _, raw = _http_req(f"{base}/api/v1/sources", headers=auth)
        assert st == 200 and json.loads(raw)["count"] == 1

        st, _, raw = _http_req(f"{base}/api/v1/governance", method="POST", body={}, headers=auth)
        assert st == 200
        gov = json.loads(raw)
        assert gov["pii_redaction_active"] is True and len(gov["pii_columns"]) > 0

        pii_col = gov["pii_columns"][0]
        st, _, raw = _http_req(
            f"{base}/api/v1/tables/describe",
            method="POST",
            body={"table": pii_col["table"], "column_filter": pii_col["column"]},
            headers=auth,
        )
        assert st == 200
        described = json.loads(raw)
        c_prof = described["columns"][0]["profile"]
        for sv in c_prof.get("sample_values", []):
            assert "REDACTED" in sv or "***" in sv

        # Error propagation -> 400 JSON
        st, _, raw = _http_req(
            f"{base}/api/v1/tables/describe",
            method="POST",
            body={"table": "nonexistent_table"},
            headers=auth,
        )
        assert st == 400 and "not found" in json.loads(raw)["error"].lower()
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_export_all_three_plugin_bundles(tmp_path: Path, ecom_snapshot: Path):
    # Export all 3 with custom snapshot & public URL
    written = export_plugins(
        tmp_path / "bundles",
        platform="all",
        server_url="https://tick.corp.example.com",
        snapshots=[f"ecom={ecom_snapshot}"],
    )
    assert set(written.keys()) == {"claude", "gemini", "chatgpt"}

    # 1. Claude Code + Claude Desktop bundle
    claude_dir = tmp_path / "bundles" / "claude"
    c_manifest = json.loads((claude_dir / ".claude-plugin" / "plugin.json").read_text(encoding="utf-8"))
    assert c_manifest["name"] == "tick"
    assert c_manifest["version"] == __version__
    c_mcp = json.loads((claude_dir / ".mcp.json").read_text(encoding="utf-8"))
    assert c_mcp["mcpServers"]["tick"]["command"] == "tick"
    assert "--snapshot" in c_mcp["mcpServers"]["tick"]["args"]
    assert (claude_dir / "claude_desktop_config.json").is_file()
    assert "name: tick-discovery" in (claude_dir / "skills" / "tick-discovery" / "SKILL.md").read_text(encoding="utf-8")
    assert (claude_dir / "commands" / "tick-discover.md").is_file()
    assert (claude_dir / "commands" / "tick-audit.md").is_file()
    assert (claude_dir / "commands" / "tick-harmonize.md").is_file()

    # 2. Gemini CLI Extension + Antigravity Plugin bundle
    gemini_dir = tmp_path / "bundles" / "gemini"
    g_ext = json.loads((gemini_dir / "gemini-extension.json").read_text(encoding="utf-8"))
    assert g_ext["name"] == "tick"
    assert g_ext["contextFileName"] == "GEMINI.md"
    assert "tick" in g_ext["mcpServers"]
    agy_manifest = json.loads((gemini_dir / "plugin.json").read_text(encoding="utf-8"))
    assert agy_manifest["name"] == "tick"
    agy_mcp = json.loads((gemini_dir / "mcp_config.json").read_text(encoding="utf-8"))
    assert "tick" in agy_mcp["mcpServers"]
    assert (gemini_dir / "GEMINI.md").is_file()
    assert (gemini_dir / "rules" / "AGENTS.md").is_file()
    assert (gemini_dir / "skills" / "tick-discovery" / "SKILL.md").is_file()
    # Validate all Gemini CLI TOML commands parse cleanly
    for cmd_toml in (gemini_dir / "commands").glob("*.toml"):
        parsed_toml = tomllib.loads(cmd_toml.read_text(encoding="utf-8"))
        assert "description" in parsed_toml and "prompt" in parsed_toml
        assert "{{args}}" in parsed_toml["prompt"]

    # 3. ChatGPT Remote MCP + Custom GPT Actions + Codex CLI bundle
    chatgpt_dir = tmp_path / "bundles" / "chatgpt"
    conn = json.loads((chatgpt_dir / "connector_config.json").read_text(encoding="utf-8"))
    assert conn["transport"] == "streamable-http"
    assert conn["mcp_endpoint"] == "https://tick.corp.example.com/mcp"
    assert conn["authentication"]["type"] == "bearer"
    oas = json.loads((chatgpt_dir / "openapi.json").read_text(encoding="utf-8"))
    assert oas["openapi"] == "3.1.0"
    assert oas["servers"][0]["url"] == "https://tick.corp.example.com"
    assert len(oas["paths"]) == 11
    codex_cfg = tomllib.loads((chatgpt_dir / "codex_config.toml").read_text(encoding="utf-8"))
    assert codex_cfg["mcp_servers"]["tick"]["command"] == "tick"
    assert "--snapshot" in codex_cfg["mcp_servers"]["tick"]["args"]
    assert (chatgpt_dir / "gpt_instructions.md").is_file()

    # Single-platform helpers also work directly
    assert export_claude_plugin(tmp_path / "solo_claude")
    assert export_gemini_plugin(tmp_path / "solo_gemini")
    assert export_chatgpt_plugin(tmp_path / "solo_chatgpt", require_auth=False)
    no_auth_oas = json.loads((tmp_path / "solo_chatgpt" / "openapi.json").read_text(encoding="utf-8"))
    assert "components" not in no_auth_oas


def test_checked_in_repo_plugins_and_cli_plugin_command(tmp_path: Path):
    repo_root = Path(__file__).resolve().parent.parent
    plugins_root = repo_root / "plugins"
    assert (plugins_root / "claude" / ".claude-plugin" / "plugin.json").is_file()
    assert (plugins_root / "gemini" / "gemini-extension.json").is_file()
    assert (plugins_root / "gemini" / "plugin.json").is_file()
    assert (plugins_root / "chatgpt" / "openapi.json").is_file()
    assert (plugins_root / "chatgpt" / "connector_config.json").is_file()

    # Every checked-in JSON & TOML file parses cleanly
    for jf in plugins_root.rglob("*.json"):
        json.loads(jf.read_text(encoding="utf-8"))
    for tf in plugins_root.rglob("*.toml"):
        tomllib.loads(tf.read_text(encoding="utf-8"))

    # CLI `tick plugin` end-to-end
    out = tmp_path / "cli_plugins"
    proc = subprocess.run(
        [sys.executable, "-m", "tick.cli", "plugin", "--platform", "all", "-o", str(out)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "claude" in proc.stdout and "gemini" in proc.stdout and "chatgpt" in proc.stdout
    assert (out / "claude" / ".claude-plugin" / "plugin.json").is_file()
    assert (out / "gemini" / "gemini-extension.json").is_file()
    assert (out / "chatgpt" / "openapi.json").is_file()


def test_http_mcp_review_hardening_origin_chunked_port_and_openapi(ecom_snapshot: Path):
    import http.client
    from tick.plugins import _render_gemini_toml_command

    srv = TickMcpServer(allow_live_discovery=False, allow_raw_pii=False)
    srv.register_snapshot_file(ecom_snapshot, name="ecom")

    # Bind to ephemeral port=0 with NO public_url -> /openapi.json must advertise actual bound port
    httpd = srv.create_http_server(host="127.0.0.1", port=0)
    port = httpd.server_address[1]
    base = f"http://127.0.0.1:{port}"
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()

    try:
        # 1. Disallowed Origin rejected with 403 Forbidden (DNS rebinding / CSRF guard)
        st, _, _ = _http_req(
            f"{base}/mcp",
            method="POST",
            body={"jsonrpc": "2.0", "id": 1, "method": "ping"},
            headers={"Origin": "https://evil.example"},
        )
        assert st == 403

        st, _, _ = _http_req(f"{base}/mcp", method="OPTIONS", headers={"Origin": "https://evil.example"})
        assert st == 403

        st, _, _ = _http_req(f"{base}/api/v1/sources", headers={"Origin": "https://evil.example"})
        assert st == 403

        # Loopback dev Origin (e.g. MCP Inspector) is allowed
        st, hdrs, _ = _http_req(
            f"{base}/mcp",
            method="POST",
            body={"jsonrpc": "2.0", "id": 1, "method": "ping"},
            headers={"Origin": "http://localhost:5173"},
        )
        assert st == 200 and hdrs.get("access-control-allow-origin") == "http://localhost:5173"

        # 2. Transfer-Encoding: chunked POST works seamlessly (reverse proxies / tunnels)
        payload = json.dumps({"jsonrpc": "2.0", "id": 7, "method": "ping"}).encode("utf-8")
        half = len(payload) // 2
        chunked_body = (
            f"{half:x}\r\n".encode("ascii")
            + payload[:half]
            + b"\r\n"
            + f"{len(payload) - half:x}\r\n".encode("ascii")
            + payload[half:]
            + b"\r\n0\r\n\r\n"
        )
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            conn.putrequest("POST", "/mcp")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("Transfer-Encoding", "chunked")
            conn.endheaders()
            conn.send(chunked_body)
            resp = conn.getresponse()
            assert resp.status == 200
            assert json.loads(resp.read()) == {"jsonrpc": "2.0", "id": 7, "result": {}}
        finally:
            conn.close()

        # 3. /openapi.json advertises actual bound port (not :0) and accurate requestBody.required
        st, _, raw = _http_req(f"{base}/openapi.json")
        assert st == 200
        spec = json.loads(raw)
        assert spec["servers"][0]["url"] == f"http://127.0.0.1:{port}"
        assert spec["paths"]["/api/v1/tables/describe"]["post"]["requestBody"]["required"] is True
        assert spec["paths"]["/api/v1/tables/list"]["post"]["requestBody"]["required"] is False
    finally:
        httpd.shutdown()
        httpd.server_close()

    # 4. TOML escaping handles backslashes and triple quotes cleanly
    rendered = _render_gemini_toml_command("Test", 'Use path C:\\tmp and """quotes""" with $ARGUMENTS')
    parsed = tomllib.loads(rendered)
    assert '"""quotes"""' in parsed["prompt"]
    assert "C:\\tmp" in parsed["prompt"]
    assert "{{args}}" in parsed["prompt"]
