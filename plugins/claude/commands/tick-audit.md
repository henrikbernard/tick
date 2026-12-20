---
description: Run a PII, ITAR/governance, CDC, and Delta/Snowflake compatibility audit via tick MCP
---

Run a comprehensive PII, governance, and platform-readiness audit using the `tick` MCP server:

1. Call `list_sources` and `get_governance_report` (filter by source/table from `$ARGUMENTS` if provided).
2. Group findings clearly into:
   - **PII Columns** (recommended column masks / redaction)
   - **Manufacturing Governance** (plant isolation row filters, commercial-sensitive masks, ITAR/IP tags)
   - **CDC Blockers & Missing PKs**
   - **Databricks Delta & Snowflake Compatibility Issues**
   - **High-Severity Data Quality Alerts**
3. Provide actionable SQL / Unity Catalog / Snowflake policy recommendations (or offer to call `generate_code` for `unity_catalog_ddl`, `snowflake_ddl`, or `odcs_contract`).
