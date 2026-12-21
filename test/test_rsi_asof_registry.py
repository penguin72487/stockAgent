"""An engineering selection cannot deploy or silently replace a rolled-back plan."""

import json

import pytest

from scripts.rsi_asof_registry import transition
from stockagent.research.rsi.engine import sha


def test_rollback_retained_and_no_silent_reactivation(tmp_path):
    config = dict(stage="fixed", decision="boundaries", domain="test", contract="v1")
    head = transition(tmp_path, config, "publish")
    assert head["active"] == sha(config) != head["control"]
    rolled = transition(tmp_path, config, "rollback")
    assert rolled["active"] == head["control"]
    for action in ("publish", "status", "rollback"):
        assert transition(tmp_path, config, action) == rolled
    restored = transition(tmp_path, config, "restore")
    assert restored["active"] == head["active"] and len(restored["events"]) == 3
    with pytest.raises(ValueError, match="different version"):
        transition(tmp_path, dict(config, decision="new"), "publish")


@pytest.mark.parametrize("file", ["state", "method"])
def test_changed_method_or_history_cannot_be_admitted(tmp_path, file):
    config = dict(stage="fixed", decision="boundaries", domain="test", contract="v1")
    state = transition(tmp_path, config, "publish")
    p = (
        tmp_path
        / "registry"
        / (state["active"] + ".json" if file == "method" else "state.json")
    )
    original = json.loads(p.read_bytes())
    if file == "method":
        original["stage"] = "modified"
    else:
        original["events"] = []
    p.write_text(json.dumps(original))
    with pytest.raises(ValueError):
        transition(tmp_path, config, "status")
