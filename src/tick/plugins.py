"""Plugin & extension bundle generators for Claude, Gemini/Antigravity, and ChatGPT.

All three ecosystems connect cleanly to tick's zero-dependency MCP server:
- Claude Code & Claude Desktop: stdio MCP (`.claude-plugin/plugin.json`, `.mcp.json`, skills, slash commands)
- Gemini CLI & Antigravity: stdio MCP (`gemini-extension.json`, `plugin.json`, `mcp_config.json`, `GEMINI.md`, rules, skills, TOML commands)
- ChatGPT & Codex CLI: Streamable HTTP MCP connector (`tick mcp --transport http`), OpenAPI 3.1 Custom GPT Actions schema, GPT instructions, and Codex CLI config
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from tick import __version__
from tick.mcp_server import build_mcp_client_config, build_openapi_spec

PluginPlatform = Literal["claude", "chatgpt", "gemini", "all"]

_REPO_URL = "https://github.com/henrikbernard/tick"

_SKILL_BODY = """# tick Database & Data-Lake Discovery Playbook

Use the `tick` MCP server whenever the user asks about database schemas, ERP/SAP tables,
OT historian telemetry, BOM hierarchies, data lineage, join paths, PII/ITAR governance,
schema drift, multi-plant harmonization, or generating Databricks / Snowflake / dbt code.

## Recommended Workflow
1. **Check loaded context first:** Call `list_sources` to see which snapshots or databases are loaded and whether live discovery or PII redaction is active.
2. **Browse compactly before deep-diving:** Call `get_overview` and `list_tables` (with `search`, `schema`, `entity_role`, `has_pii`, `has_telemetry`, or `has_hierarchy` filters) rather than dumping every table at once.
3. **Verify schemas & join keys before writing SQL:**
   - Call `describe_table` on candidate tables to check exact column names, types, PKs, legacy date encodings (`YYYYMMDD`, Julian, Excel serial), and bad OT quality columns.
   - Call `get_relationships` with `from_table` and `to_table` to compute the shortest verified join path instead of guessing join columns.
   - Call `get_lineage` to inspect upstream/downstream view dependencies and FK relationships.
4. **Enforce governance & PII guardrails:**
   - Always call `get_governance_report` before proposing Gold/analytics SQL or sharing sample data.
   - Never expose raw PII (`email`, `ssn`, `phone`, `date_of_birth`), ITAR/export-controlled paths, or commercial-sensitive pricing columns in downstream Gold marts unless explicitly masked/authorized.
   - Apply `plant_isolation_key` filters (`plant_id`, `WERKS`) when querying multi-plant datasets.
5. **Generate production artifacts on demand:**
   - Use `generate_code` for Unity Catalog DDL, Lakeflow DLT pipelines, Snowflake DDL / Dynamic Tables / DMFs, Cortex Analyst YAML, Databricks Metric Views, Genie instructions, dbt manifests/macros/sources, DQX checks, or ODCS v3.0 data contracts.
   - Use `diff_sources` for CI schema-drift checks and `harmonize_sources` for multi-plant unified Silver `UNION ALL` views.
"""

_DISCOVER_CMD_PROMPT = """Inspect the loaded database or file-lake source using the `tick` MCP server:

1. Call `list_sources` and `get_overview` (if a specific source or database path was given in `$ARGUMENTS`, use it—or call `discover_source` if live discovery is enabled and a new path/URL was provided).
2. Call `list_tables` to summarize tables by entity role (`fact`, `dimension`, `event_log`, `bridge`, `reference`, `view`), row counts, CDC readiness, and flags (`NO_PK`, `PII`, `GOV`, `OT_TELEMETRY`, `HIERARCHY`).
3. Highlight the top high/medium quality, CDC, Delta/Snowflake compatibility, and governance alerts.
4. Recommend concrete next steps (migration wave plan, dbt project export, or deep-dive on specific tables).
"""

_AUDIT_CMD_PROMPT = """Run a comprehensive PII, governance, and platform-readiness audit using the `tick` MCP server:

1. Call `list_sources` and `get_governance_report` (filter by source/table from `$ARGUMENTS` if provided).
2. Group findings clearly into:
   - **PII Columns** (recommended column masks / redaction)
   - **Manufacturing Governance** (plant isolation row filters, commercial-sensitive masks, ITAR/IP tags)
   - **CDC Blockers & Missing PKs**
   - **Databricks Delta & Snowflake Compatibility Issues**
   - **High-Severity Data Quality Alerts**
3. Provide actionable SQL / Unity Catalog / Snowflake policy recommendations (or offer to call `generate_code` for `unity_catalog_ddl`, `snowflake_ddl`, or `odcs_contract`).
"""

_HARMONIZE_CMD_PROMPT = """Analyze multi-plant schema drift and harmonization using the `tick` MCP server:

1. Call `list_sources` to verify at least 2 plant/site sources are loaded (or load them if paths are passed in `$ARGUMENTS` and live discovery is enabled).
2. Call `harmonize_sources` with `use_glossary=true` (and `target_platform='snowflake'` if Snowflake is requested in `$ARGUMENTS`, otherwise `databricks`).
3. Summarize:
   - Tables present in all plants vs missing in specific sites
   - Primary key divergences
   - Column type conflicts requiring explicit casts
   - Site-specific columns and ERP/MES glossary matches
4. Offer to re-run `harmonize_sources` with `include_sql=true` to emit unified multi-plant Silver `UNION ALL` SQL.
"""


def _write_json(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return path


def _write_text(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text.rstrip() + "\n", encoding="utf-8")
    return path


def _mcp_server_entry(
    snapshots: list[str] | None = None,
    targets: list[str] | None = None,
    allow_live_discovery: bool | None = None,
    allow_raw_pii: bool = False,
    command: str = "tick",
) -> dict:
    cfg = build_mcp_client_config(
        snapshots=snapshots,
        targets=targets,
        allow_live_discovery=allow_live_discovery,
        allow_raw_pii=allow_raw_pii,
        command=command,
    )
    return cfg["mcpServers"]["tick"]


def _toml_str(val: str) -> str:
    return json.dumps(val)


def _render_gemini_toml_command(description: str, prompt: str) -> str:
    gemini_prompt = (
        prompt.replace("$ARGUMENTS", "{{args}}")
        .strip()
        .replace("\\", "\\\\")
        .replace('"""', '\\"\\"\\"')
    )
    return (
        f"description = {_toml_str(description)}\n"
        f'prompt = """\n{gemini_prompt}\n"""\n'
    )


def export_claude_plugin(
    out_dir: Path | str,
    snapshots: list[str] | None = None,
    targets: list[str] | None = None,
    allow_live_discovery: bool | None = None,
    allow_raw_pii: bool = False,
    command: str = "tick",
) -> list[Path]:
    """Export a ready-to-install Claude Code plugin & Claude Desktop MCP bundle."""
    root = Path(out_dir)
    mcp_entry = _mcp_server_entry(
        snapshots=snapshots,
        targets=targets,
        allow_live_discovery=allow_live_discovery,
        allow_raw_pii=allow_raw_pii,
        command=command,
    )
    written: list[Path] = []

    manifest = {
        "name": "tick",
        "version": __version__,
        "description": (
            "Universal database & data-lake discovery, lineage, PII/ITAR governance, "
            "multi-plant harmonization, and Databricks/Snowflake/dbt code generation via MCP."
        ),
        "author": {"name": "tick contributors"},
        "homepage": _REPO_URL,
        "repository": _REPO_URL,
        "license": "MIT",
        "keywords": [
            "database",
            "data-engineering",
            "mcp",
            "databricks",
            "snowflake",
            "dbt",
            "lineage",
            "pii",
            "governance",
        ],
    }
    written.append(_write_json(root / ".claude-plugin" / "plugin.json", manifest))
    written.append(_write_json(root / ".mcp.json", {"mcpServers": {"tick": mcp_entry}}))
    written.append(_write_json(root / "claude_desktop_config.json", {"mcpServers": {"tick": mcp_entry}}))

    skill_md = (
        "---\n"
        "name: tick-discovery\n"
        "description: >-\n"
        "  Inspect databases, ERP/SAP schemas, OT telemetry, BOM hierarchies, lineage, verified SQL join paths,\n"
        "  PII/ITAR governance, schema drift, and Databricks/Snowflake/dbt artifacts using the tick MCP server.\n"
        "---\n\n"
        + _SKILL_BODY
    )
    written.append(_write_text(root / "skills" / "tick-discovery" / "SKILL.md", skill_md))

    cmd_specs = [
        ("tick-discover.md", "Inspect database/file-lake overview, table roles, CDC readiness, and alerts via tick MCP", _DISCOVER_CMD_PROMPT),
        ("tick-audit.md", "Run a PII, ITAR/governance, CDC, and Delta/Snowflake compatibility audit via tick MCP", _AUDIT_CMD_PROMPT),
        ("tick-harmonize.md", "Analyze cross-plant schema drift and generate unified Silver SQL via tick MCP", _HARMONIZE_CMD_PROMPT),
    ]
    for fname, desc, prompt in cmd_specs:
        content = f"---\ndescription: {desc}\n---\n\n{prompt}"
        written.append(_write_text(root / "commands" / fname, content))

    readme = f"""# tick Plugin for Claude (Claude Code & Claude Desktop)

Bundles the `tick` zero-dependency MCP server, the `tick-discovery` Agent Skill, and three slash commands:
- `/tick:tick-discover` — Overview, entity roles, CDC readiness & alerts
- `/tick:tick-audit` — PII, ITAR/commercial governance & platform compatibility audit
- `/tick:tick-harmonize` — Multi-plant schema harmonization & unified Silver SQL

## Prerequisites
Install `tick`:
```bash
pip install -e ".[duckdb]"
```

## Install in Claude Code
Load directly from this plugin directory:
```bash
claude --plugin-dir {root.as_posix()}
```
Or customize with your own preloaded snapshot(s):
```bash
tick plugin --platform claude -o ./my-tick-claude-plugin --snapshot ohio=./ohio/snapshot.json
claude --plugin-dir ./my-tick-claude-plugin
```

## Install in Claude Desktop
Merge `claude_desktop_config.json` into your Claude Desktop configuration file:
- **macOS:** `~/Library/Application Support/Claude/claude_desktop_config.json`
- **Linux:** `~/.config/Claude/claude_desktop_config.json`
- **Windows:** `%APPDATA%\\Claude\\claude_desktop_config.json`
"""
    written.append(_write_text(root / "README.md", readme))
    return written


def export_gemini_plugin(
    out_dir: Path | str,
    snapshots: list[str] | None = None,
    targets: list[str] | None = None,
    allow_live_discovery: bool | None = None,
    allow_raw_pii: bool = False,
    command: str = "tick",
) -> list[Path]:
    """Export a combined Gemini CLI Extension (`gemini-extension.json`) & Antigravity Plugin (`plugin.json`)."""
    root = Path(out_dir)
    mcp_entry = _mcp_server_entry(
        snapshots=snapshots,
        targets=targets,
        allow_live_discovery=allow_live_discovery,
        allow_raw_pii=allow_raw_pii,
        command=command,
    )
    written: list[Path] = []

    # 1. Gemini CLI extension manifest
    gemini_ext = {
        "name": "tick",
        "version": __version__,
        "description": (
            "Universal database & data-lake discovery, lineage, PII/ITAR governance, "
            "multi-plant harmonization, and Databricks/Snowflake/dbt code generation via MCP."
        ),
        "contextFileName": "GEMINI.md",
        "mcpServers": {"tick": mcp_entry},
    }
    written.append(_write_json(root / "gemini-extension.json", gemini_ext))

    # 2. Native Antigravity plugin manifest & MCP config
    agy_manifest = {
        "name": "tick",
        "author": {"name": "tick contributors", "url": _REPO_URL},
        "homepage": _REPO_URL,
        "repository": {"type": "git", "url": _REPO_URL},
    }
    written.append(_write_json(root / "plugin.json", agy_manifest))
    written.append(_write_json(root / "mcp_config.json", {"mcpServers": {"tick": mcp_entry}}))

    # 3. Context / Rules files
    written.append(_write_text(root / "GEMINI.md", _SKILL_BODY))
    written.append(_write_text(root / "rules" / "AGENTS.md", _SKILL_BODY))

    # 4. Progressive-disclosure skill for Antigravity / Gemini
    skill_md = (
        "---\n"
        "name: tick-discovery\n"
        "description: >-\n"
        "  Use the tick MCP server to inspect discovered database/file-lake schemas, verified join paths,\n"
        "  lineage, PII/ITAR governance, multi-plant harmonization, and Databricks/Snowflake/dbt code.\n"
        "---\n\n"
        + _SKILL_BODY
    )
    written.append(_write_text(root / "skills" / "tick-discovery" / "SKILL.md", skill_md))

    # 5. Gemini CLI TOML slash commands
    written.append(
        _write_text(
            root / "commands" / "tick-discover.toml",
            _render_gemini_toml_command(
                "Inspect database/file-lake overview, table roles, CDC readiness, and alerts via tick MCP",
                _DISCOVER_CMD_PROMPT,
            ),
        )
    )
    written.append(
        _write_text(
            root / "commands" / "tick-audit.toml",
            _render_gemini_toml_command(
                "Run a PII, ITAR/governance, CDC, and Delta/Snowflake compatibility audit via tick MCP",
                _AUDIT_CMD_PROMPT,
            ),
        )
    )
    written.append(
        _write_text(
            root / "commands" / "tick-harmonize.toml",
            _render_gemini_toml_command(
                "Analyze cross-plant schema drift and generate unified Silver SQL via tick MCP",
                _HARMONIZE_CMD_PROMPT,
            ),
        )
    )

    readme = f"""# tick Extension for Gemini CLI & Antigravity

Dual-format bundle compatible with both **Gemini CLI** (`gemini-extension.json`, `GEMINI.md`, `commands/*.toml`)
and **Google Antigravity** (`plugin.json`, `mcp_config.json`, `rules/AGENTS.md`, `skills/tick-discovery/SKILL.md`).

## Prerequisites
Install `tick`:
```bash
pip install -e ".[duckdb]"
```

## Install in Gemini CLI
```bash
gemini extensions install {root.as_posix()}
```

## Install in Antigravity
Copy or link this directory into your workspace `.agents/plugins/tick/` (or global `~/.gemini/config/plugins/tick/`), or generate a snapshot-preloaded bundle:
```bash
tick plugin --platform gemini -o ./.agents/plugins/tick --snapshot ohio=./ohio/snapshot.json
```
"""
    written.append(_write_text(root / "README.md", readme))
    return written


def export_chatgpt_plugin(
    out_dir: Path | str,
    server_url: str = "http://127.0.0.1:8765",
    require_auth: bool = True,
    snapshots: list[str] | None = None,
    targets: list[str] | None = None,
    allow_live_discovery: bool | None = None,
    allow_raw_pii: bool = False,
    command: str = "tick",
) -> list[Path]:
    """Export ChatGPT Remote MCP Connector, Custom GPT Actions (OpenAPI 3.1), and Codex CLI bundle."""
    root = Path(out_dir)
    base_url = server_url.rstrip("/")
    written: list[Path] = []

    # 1. OpenAPI 3.1 schema for ChatGPT Custom GPT Actions
    openapi_spec = build_openapi_spec(server_url=base_url, require_auth=require_auth)
    written.append(_write_json(root / "openapi.json", openapi_spec))

    # 2. ChatGPT Remote MCP Connector (Streamable HTTP) metadata
    connector_cfg = {
        "name": "tick Database Discovery",
        "version": __version__,
        "description": (
            "Read-only database & data-lake schema, lineage, verified join-path, PII/ITAR governance, "
            "multi-plant harmonization, and Databricks/Snowflake/dbt code generation MCP server."
        ),
        "transport": "streamable-http",
        "mcp_endpoint": f"{base_url}/mcp",
        "openapi_url": f"{base_url}/openapi.json",
        "health_url": f"{base_url}/health",
        "authentication": {
            "type": "bearer" if require_auth else "none",
            "header": "Authorization",
            "scheme": "Bearer",
            "env_var": "TICK_MCP_AUTH_TOKEN",
        },
        "pii_redaction_active": not allow_raw_pii,
    }
    written.append(_write_json(root / "connector_config.json", connector_cfg))

    # 3. Ready-to-paste Custom GPT / ChatGPT Project instructions
    gpt_instructions = (
        "You are a senior data engineer and governance architect backed by the `tick` discovery connector.\n\n"
        + _SKILL_BODY
        + "\n## Action / Tool Naming Note\n"
        "If connected via **ChatGPT Remote MCP Connector**, call the snake_case MCP tools (`list_sources`, "
        "`list_tables`, `describe_table`, `get_relationships`, `get_lineage`, `get_governance_report`, "
        "`generate_code`, `diff_sources`, `harmonize_sources`).\n"
        "If connected via **Custom GPT Actions (OpenAPI)**, call the corresponding camelCase operations "
        "(`listSources`, `listTables`, `describeTable`, `getRelationships`, `getLineage`, "
        "`getGovernanceReport`, `generateCode`, `diffSources`, `harmonizeSources`).\n"
    )
    written.append(_write_text(root / "gpt_instructions.md", gpt_instructions))

    # 4. OpenAI Codex CLI config snippet (~/.codex/config.toml)
    mcp_entry = _mcp_server_entry(
        snapshots=snapshots,
        targets=targets,
        allow_live_discovery=allow_live_discovery,
        allow_raw_pii=allow_raw_pii,
        command=command,
    )
    args_toml = ", ".join(_toml_str(a) for a in mcp_entry["args"])
    codex_toml = (
        "# Add this block to ~/.codex/config.toml (or .codex/config.toml)\n"
        "[mcp_servers.tick]\n"
        f"command = {_toml_str(mcp_entry['command'])}\n"
        f"args = [{args_toml}]\n"
    )
    written.append(_write_text(root / "codex_config.toml", codex_toml))

    readme = f"""# tick Plugin for ChatGPT & OpenAI Codex

Supports all three OpenAI integration modes:
1. **ChatGPT Remote MCP Connector (Recommended)** — Streamable HTTP MCP (`/mcp`)
2. **Custom GPT Actions** — OpenAPI 3.1 schema (`openapi.json` + `/api/v1/*`)
3. **OpenAI Codex CLI** — Local stdio MCP (`codex_config.toml`)

## 1. Start the tick Streamable HTTP MCP Server
```bash
export TICK_MCP_AUTH_TOKEN="replace-with-strong-random-token"
tick mcp \\
  --transport http \\
  --host 127.0.0.1 \\
  --port 8765 \\
  --snapshot ohio=./ohio-discovery/snapshot.json
```
Expose securely over HTTPS via a reverse proxy or tunnel (e.g., Cloudflare Tunnel, ngrok, or internal gateway), then pass `--public-url https://your-host.example.com` so `/openapi.json` advertises the public HTTPS origin.

## 2. Connect in ChatGPT (Remote MCP Connector)
1. Open **ChatGPT → Settings → Connectors / Apps → Create custom connector**.
2. Set **MCP Server URL** to `{base_url}/mcp` (replace with your HTTPS URL).
3. Configure **Authentication → Bearer Token** matching `TICK_MCP_AUTH_TOKEN`.
4. Paste `gpt_instructions.md` into your ChatGPT Project or Custom Instructions.

## 3. Connect via Custom GPT Actions (OpenAPI 3.1)
1. In **My GPTs → Create a GPT → Configure → Actions → Create new action**.
2. Import `openapi.json` (or import from URL `{base_url}/openapi.json`).
3. Set **Authentication → API Key → Bearer** matching `TICK_MCP_AUTH_TOKEN`.
4. Paste `gpt_instructions.md` into the GPT's **Instructions**.

## 4. Connect in OpenAI Codex CLI (Local Stdio)
Append `codex_config.toml` to `~/.codex/config.toml` (no HTTP server required).
"""
    written.append(_write_text(root / "README.md", readme))
    return written


def export_plugins(
    out_dir: Path | str,
    platform: PluginPlatform = "all",
    server_url: str = "http://127.0.0.1:8765",
    require_auth: bool = True,
    snapshots: list[str] | None = None,
    targets: list[str] | None = None,
    allow_live_discovery: bool | None = None,
    allow_raw_pii: bool = False,
    command: str = "tick",
) -> dict[str, list[Path]]:
    """Export one or all AI platform plugin bundles (`claude`, `gemini`, `chatgpt`)."""
    root = Path(out_dir)
    results: dict[str, list[Path]] = {}
    if platform == "all":
        results["claude"] = export_claude_plugin(
            root / "claude",
            snapshots=snapshots,
            targets=targets,
            allow_live_discovery=allow_live_discovery,
            allow_raw_pii=allow_raw_pii,
            command=command,
        )
        results["gemini"] = export_gemini_plugin(
            root / "gemini",
            snapshots=snapshots,
            targets=targets,
            allow_live_discovery=allow_live_discovery,
            allow_raw_pii=allow_raw_pii,
            command=command,
        )
        results["chatgpt"] = export_chatgpt_plugin(
            root / "chatgpt",
            server_url=server_url,
            require_auth=require_auth,
            snapshots=snapshots,
            targets=targets,
            allow_live_discovery=allow_live_discovery,
            allow_raw_pii=allow_raw_pii,
            command=command,
        )
    elif platform == "claude":
        results["claude"] = export_claude_plugin(
            root,
            snapshots=snapshots,
            targets=targets,
            allow_live_discovery=allow_live_discovery,
            allow_raw_pii=allow_raw_pii,
            command=command,
        )
    elif platform == "gemini":
        results["gemini"] = export_gemini_plugin(
            root,
            snapshots=snapshots,
            targets=targets,
            allow_live_discovery=allow_live_discovery,
            allow_raw_pii=allow_raw_pii,
            command=command,
        )
    elif platform == "chatgpt":
        results["chatgpt"] = export_chatgpt_plugin(
            root,
            server_url=server_url,
            require_auth=require_auth,
            snapshots=snapshots,
            targets=targets,
            allow_live_discovery=allow_live_discovery,
            allow_raw_pii=allow_raw_pii,
            command=command,
        )
    else:
        raise ValueError(f"Unsupported plugin platform: {platform}")
    return results
