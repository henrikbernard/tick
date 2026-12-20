---
description: Inspect database/file-lake overview, table roles, CDC readiness, and alerts via tick MCP
---

Inspect the loaded database or file-lake source using the `tick` MCP server:

1. Call `list_sources` and `get_overview` (if a specific source or database path was given in `$ARGUMENTS`, use it—or call `discover_source` if live discovery is enabled and a new path/URL was provided).
2. Call `list_tables` to summarize tables by entity role (`fact`, `dimension`, `event_log`, `bridge`, `reference`, `view`), row counts, CDC readiness, and flags (`NO_PK`, `PII`, `GOV`, `OT_TELEMETRY`, `HIERARCHY`).
3. Highlight the top high/medium quality, CDC, Delta/Snowflake compatibility, and governance alerts.
4. Recommend concrete next steps (migration wave plan, dbt project export, or deep-dive on specific tables).
