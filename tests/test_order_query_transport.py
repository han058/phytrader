from unittest.mock import Mock

import pytest
import requests

import upbit_api


@pytest.fixture
def client(monkeypatch):
    api = upbit_api.UpbitAPI.__new__(upbit_api.UpbitAPI)
    api.logger, api.upbit, api._rate_limit = Mock(), Mock(), Mock()
    api.upbit._request_headers.return_value = {"Authorization": "test"}
    get = Mock()
    monkeypatch.setattr(upbit_api.requests, "get", get)
    monkeypatch.setattr(upbit_api.time, "sleep", lambda _: None)
    get.return_value.status_code = 200
    return api, get


def test_complete_buy_by_uuid_signed_query_no_body(client):
    api, get = client
    fill = {"uuid": "order-id", "state": "done", "executed_volume": "28.18011695",
            "remaining_volume": "0", "trades": [{"funds": "12345"}]}
    get.return_value.json.return_value = fill
    assert api.get_order("order-id") == fill
    get.assert_called_once_with("https://api.upbit.com/v1/order", params={"uuid": "order-id"},
                                headers={"Authorization": "test"}, timeout=(2, 5), allow_redirects=False)
    api.upbit._request_headers.assert_called_once_with({"uuid": "order-id"})


@pytest.mark.parametrize("payload", [
    {"error": {"name": "done_order"}},
    {"state": "done", "uuid": "order-id"},
    {"state": "done", "uuid": "another", "executed_volume": "2"},
])
def test_never_confirm_unverified_fills(client, payload):
    api, get = client
    get.return_value.json.return_value = payload
    assert api.get_order("order-id") is None


def test_html_error_never_becomes_empty_open_orders(client):
    api, get = client
    get.return_value.raise_for_status.side_effect = requests.HTTPError("403")
    assert api.get_order("KRW-TEST") is None
    assert get.call_count == 3
    get.return_value.json.assert_not_called()


@pytest.mark.parametrize("state,path", [("wait","open"),("watch","open"),("cancel","closed"),("done","closed")])
def test_list_routing(client, state, path):
    api, get = client
    rows = [{"uuid": "oid", "market": "KRW-TEST", "state": state}]
    get.return_value.json.return_value = rows
    assert (api.get_order("KRW-TEST") if state == "wait" else api.get_orders("KRW-TEST", state)) == rows
    assert get.call_args.args[0].endswith("/orders/" + path)
    assert get.call_args.kwargs["params"] == api.upbit._request_headers.call_args.args[0]
