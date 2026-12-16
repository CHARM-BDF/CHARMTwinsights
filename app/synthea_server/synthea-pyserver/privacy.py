"""Data privacy class vocabulary for the ``urn:charm:datatype`` tag.

NOTE: these constants are mirrored in app/stat_server_py/pyserver/privacy.py
and must be kept in sync.
"""
from __future__ import annotations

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
GENERATED_CLASS = "synthetic-simulated"


def normalize_privacy_class(value: str | None) -> str:
    """Return the canonical privacy class for ``value``.

    None/blank gives the import default; legacy aliases are mapped.
    Raises ValueError for anything else.
    """
    if value is None or not value.strip():
        return DEFAULT_IMPORT_CLASS
    code = value.strip().lower()
    code = LEGACY_ALIASES.get(code, code)
    if code not in PRIVACY_CLASSES:
        raise ValueError(
            f"Invalid privacy class '{value}'. Must be one of: {', '.join(PRIVACY_CLASSES)}"
        )
    return code


def is_synthetic(code: str | None) -> bool:
    """True for synthetic-* classes and the legacy ``synthetic`` code."""
    return bool(code) and (code == "synthetic" or code.startswith("synthetic-"))
