# tick Plugin for Claude (Claude Code & Claude Desktop)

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
claude --plugin-dir plugins/claude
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
- **Windows:** `%APPDATA%\Claude\claude_desktop_config.json`
