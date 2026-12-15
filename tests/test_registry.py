"""contract/registry.py against a fake schema registry: what is registered, checked and shown."""

from types import SimpleNamespace

import pytest

from contract import registry
from contract.transaction import SCHEMA_PATH, SUBJECT


class FakeRegistry:
    def __init__(self, compatible=True):
        self.compatible = compatible
        self.calls = []

    def set_compatibility(self, subject, level):
        self.calls.append(("set_compatibility", subject, level))

    def register_schema(self, subject, schema):
        self.calls.append(("register", subject, schema.schema_type))
        return 7

    def test_compatibility(self, subject, schema):
        self.calls.append(("test", subject))
        return self.compatible

    def get_latest_version(self, subject):
        return SimpleNamespace(version=3, schema_id=7)

    def get_compatibility(self, subject):
        return "BACKWARD"


@pytest.fixture
def fake(monkeypatch):
    sr = FakeRegistry()
    monkeypatch.setattr(registry, "client", lambda: sr)
    return sr


def test_register_sets_backward_compatibility_before_registering(fake):
    assert registry.register() == 7
    assert fake.calls == [
        ("set_compatibility", SUBJECT, "BACKWARD"),
        ("register", SUBJECT, "JSON"),
    ]


def test_check_exits_1_for_an_incompatible_schema(fake):
    registry.main(["register"])
    with pytest.raises(SystemExit) as ok:
        registry.main(["check", str(SCHEMA_PATH)])
    assert ok.value.code == 0
    fake.compatible = False
    with pytest.raises(SystemExit) as refused:
        registry.main(["check", str(SCHEMA_PATH)])
    assert refused.value.code == 1


def test_show_logs_the_latest_version_and_mode(fake, caplog):
    caplog.set_level("INFO")
    registry.main(["show"])
    assert '"version": 3' in caplog.text and '"compatibility": "BACKWARD"' in caplog.text
