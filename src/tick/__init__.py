"""tick: Universal automatic database discovery for data engineering."""

__version__ = "0.8.0"

from tick.diff import diff_snapshots, load_snapshot
from tick.engine import discover_database
from tick.harmonize import harmonize_snapshots
from tick.mcp_server import TickMcpServer
from tick.models import DiscoveryConfig, DiscoveryResult, HarmonizationReport, SnapshotDiff
from tick.plugins import (
    export_chatgpt_plugin,
    export_claude_plugin,
    export_gemini_plugin,
    export_plugins,
)

__all__ = [
    "__version__",
    "DiscoveryConfig",
    "DiscoveryResult",
    "HarmonizationReport",
    "SnapshotDiff",
    "TickMcpServer",
    "discover_database",
    "diff_snapshots",
    "harmonize_snapshots",
    "load_snapshot",
    "export_plugins",
    "export_claude_plugin",
    "export_gemini_plugin",
    "export_chatgpt_plugin",
]
