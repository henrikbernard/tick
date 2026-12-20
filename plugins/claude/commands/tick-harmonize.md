---
description: Analyze cross-plant schema drift and generate unified Silver SQL via tick MCP
---

Analyze multi-plant schema drift and harmonization using the `tick` MCP server:

1. Call `list_sources` to verify at least 2 plant/site sources are loaded (or load them if paths are passed in `$ARGUMENTS` and live discovery is enabled).
2. Call `harmonize_sources` with `use_glossary=true` (and `target_platform='snowflake'` if Snowflake is requested in `$ARGUMENTS`, otherwise `databricks`).
3. Summarize:
   - Tables present in all plants vs missing in specific sites
   - Primary key divergences
   - Column type conflicts requiring explicit casts
   - Site-specific columns and ERP/MES glossary matches
4. Offer to re-run `harmonize_sources` with `include_sql=true` to emit unified multi-plant Silver `UNION ALL` SQL.
