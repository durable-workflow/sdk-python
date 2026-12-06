"""Wire identity of a portable workflow history export."""

BUNDLE_SCHEMA = "durable-workflow.v2.history-export"
PORTABLE_BUNDLE_SCHEMA = "durable-workflow.portable.history-export"
TRACKED_BUNDLE_SCHEMA_VERSION = 3
SUPPORTED_BUNDLE_SCHEMA_VERSIONS = frozenset({1, 2, TRACKED_BUNDLE_SCHEMA_VERSION})
