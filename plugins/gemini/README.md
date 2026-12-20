# tick Extension for Gemini CLI & Antigravity

Dual-format bundle compatible with both **Gemini CLI** (`gemini-extension.json`, `GEMINI.md`, `commands/*.toml`)
and **Google Antigravity** (`plugin.json`, `mcp_config.json`, `rules/AGENTS.md`, `skills/tick-discovery/SKILL.md`).

## Prerequisites
Install `tick`:
```bash
pip install -e ".[duckdb]"
```

## Install in Gemini CLI
```bash
gemini extensions install plugins/gemini
```

## Install in Antigravity
Copy or link this directory into your workspace `.agents/plugins/tick/` (or global `~/.gemini/config/plugins/tick/`), or generate a snapshot-preloaded bundle:
```bash
tick plugin --platform gemini -o ./.agents/plugins/tick --snapshot ohio=./ohio/snapshot.json
```
