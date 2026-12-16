"""Data privacy class vocabulary for the ``urn:charm:datatype`` tag.

NOTE: these constants mirror app/synthea_server/synthea-pyserver/privacy.py
and must be kept in sync. The services are separate containers, so this
file is a copy, not an import.
"""
from __future__ import annotations

from typing import Any

PRIVACY_TAG_SYSTEM = "urn:charm:datatype"

PRIVACY_CLASSES: tuple[str, ...] = (
    "synthetic-simulated",
    "synthetic-learned",
    "real-deidentified",
    "real-identifiable",
)

# Legacy tag codes found on previously stored data; never rewritten, only interpreted.
LEGACY_ALIASES = {
    "synthetic": "synthetic-simulated",
    "external": "real-deidentified",
}

DEFAULT_IMPORT_CLASS = "real-identifiable"


def privacy_class_of(code: Any) -> str:
    """Normalized privacy class for a stored tag code. Never raises.

    Known classes map to themselves, legacy aliases to their class; None,
    non-strings and unknown codes fall back to the most restrictive class.
    """
    if not isinstance(code, str):
        return DEFAULT_IMPORT_CLASS
    code = LEGACY_ALIASES.get(code, code)
    return code if code in PRIVACY_CLASSES else DEFAULT_IMPORT_CLASS
