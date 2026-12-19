"""#18: the one-shot HTTP 401 replay of a command POST is safe only while every command is an
absolute-state setter.  This pins that property: if a toggle/relative/incremental command is
ever added, this test fails and forces a review of the replay in ``request()``.
"""
import sys
from unittest.mock import MagicMock, patch

import pytest

sys.argv = ["thermowatt_bridge.py"]

import thermowatt_bridge as bridge_module  # noqa: E402
from thermowatt_bridge import MyThermowattBridge  # noqa: E402

# endpoint -> the only body keys an absolute-state command may carry
ABSOLUTE_COMMANDS = {
    "/manual": {"T_SetPoint"},   # explicit target temperature
    "/eco": set(), "/auto": set(), "/off": set(),   # fixed modes, no body
    "/holiday": {"end_date"},    # explicit calendar date, computed once per command
}
COMMANDS = [("TEMP", "50"), ("TEMP", "70"), ("MODE", "Manual"), ("MODE", "Eco"),
            ("MODE", "Auto"), ("MODE", "Holiday"), ("MODE", "Off")]


def _resp(code, body=None):
    r = MagicMock()
    r.status_code, r.headers = code, {}
    if body is None:
        r.json.side_effect = ValueError("no body")
    else:
        r.json.return_value = body
    return r


@pytest.fixture
def bridge(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge_module, "CONFIG_FILE", str(tmp_path / "config.json"))
    with patch("thermowatt_bridge.mqtt.Client") as factory:
        factory.return_value = MagicMock()
        b = MyThermowattBridge()
    b.config["devices"]["SN"] = {"name": "HWS", "last_setpoint": 60}
    b.login = MagicMock()
    return b


@pytest.mark.parametrize("topic,payload", COMMANDS)
def test_every_command_is_absolute_state_and_replays_identically(bridge, topic, payload):
    bridge.session.request = MagicMock(side_effect=[_resp(401, {"success": False}), _resp(200)])
    bridge.session.post = MagicMock(return_value=_resp(
        200, {"result": {"accessToken": "a", "refreshToken": "r"}}))
    msg = MagicMock(retain=False, topic=f"P/SN/CMD/{topic}", payload=payload.encode())
    bridge.on_mqtt_message(None, None, msg)

    first, replay = bridge.session.request.call_args_list
    assert first.args == replay.args and first.kwargs == replay.kwargs   # byte-identical request
    endpoint = first.args[1].replace(bridge.BASE_URL, "")
    assert endpoint in ABSOLUTE_COMMANDS, f"new command endpoint {endpoint}: review the 401 replay"
    body_keys = set((first.kwargs.get("json") or {}).keys())
    assert body_keys <= ABSOLUTE_COMMANDS[endpoint]
    assert bridge._command_state["SN"][topic]["status"] == "pending"     # confirmed only by readback
