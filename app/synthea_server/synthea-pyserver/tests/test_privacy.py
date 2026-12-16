import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from privacy import (  # noqa: E402
    PRIVACY_CLASSES,
    normalize_privacy_class,
    is_synthetic,
)


def test_normalize_accepts_classes():
    for c in PRIVACY_CLASSES:
        assert normalize_privacy_class(c) == c


def test_normalize_accepts_aliases_case_and_whitespace():
    assert normalize_privacy_class("External") == "real-deidentified"
    assert normalize_privacy_class(" synthetic ") == "synthetic-simulated"


def test_normalize_defaults_to_real_identifiable():
    assert normalize_privacy_class(None) == normalize_privacy_class("") == "real-identifiable"


def test_normalize_rejects_unknown():
    with pytest.raises(ValueError, match="Invalid privacy class 'invalid-type'"):
        normalize_privacy_class("invalid-type")


def test_is_synthetic_recognizes_legacy_code():
    assert is_synthetic("synthetic") and is_synthetic("synthetic-learned")
    assert not is_synthetic("real-deidentified") and not is_synthetic(None)
