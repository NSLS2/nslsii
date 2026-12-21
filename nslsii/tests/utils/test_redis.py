"""Tests for redis-related parameter changes in utils, __init__, and sync_experiment."""

from unittest.mock import ANY, MagicMock, patch, mock_open

import httpx2
import pytest
import redis
from tiled.client.utils import handle_error

import sys

import nslsii
from nslsii.utils.redis import open_redis_client
from nslsii.sync_experiment.sync_experiment import switch_proposal

# The __init__.py of nslsii.sync_experiment re-exports a function called
# sync_experiment, which shadows the module of the same name. We need the
# actual module object for patch.object, so grab it from sys.modules.
_sync_mod = sys.modules["nslsii.sync_experiment.sync_experiment"]


# ---------------------------------------------------------------------------
# open_redis_client tests
# ---------------------------------------------------------------------------


@patch("nslsii.utils.redis.os.getenv", return_value=None)
@patch("nslsii.utils.redis.socket.gethostname", return_value="xf12id1-ws1")
@patch("nslsii.utils.redis.Redis")
def test_open_redis_client_uses_redis_location_for_ssl(
    mock_redis, mock_hostname, mock_getenv
):
    """redis_location should override hostname-based lookup when using SSL."""
    # "opls" matches "xf12id1-opls-redis1.nsls2.bnl.gov" in redis_hosts
    with patch("builtins.open", mock_open(read_data="secret")):
        open_redis_client(redis_ssl=True, redis_location="opls")

    call_kwargs = mock_redis.call_args[1]
    assert "opls" in call_kwargs["host"]
    assert call_kwargs["ssl"] is True


@patch("nslsii.utils.redis.os.getenv", return_value=None)
@patch("nslsii.utils.redis.Redis")
def test_open_redis_client_passes_redis_db(mock_redis, mock_getenv):
    """redis_db should be forwarded to the Redis constructor."""
    open_redis_client(redis_url="localhost", redis_db=3)

    call_kwargs = mock_redis.call_args[1]
    assert call_kwargs["db"] == 3


# ---------------------------------------------------------------------------
# configure_base tests
# ---------------------------------------------------------------------------


_configure_base_minimal = dict(
    broker_name=MagicMock(),
    bec=False,
    epics_context=False,
    magics=False,
    mpl=False,
    configure_logging=False,
    pbar=False,
    ipython_logging=False,
)


@pytest.mark.parametrize(
    "beamline, endstation, expected_prefix",
    [
        ("SMI", None, "smi-md-"),
        ("SMI", "opls", "smi-opls-md-"),
        ("sst1", None, "sst-md-"),
    ],
)
@patch("nslsii.open_redis_client")
def test_configure_base_redis_prefix_from_env(
    mock_open_rc, monkeypatch, beamline, endstation, expected_prefix
):
    """RE.md must read the same prefix that sync-experiment writes."""
    monkeypatch.setenv("BEAMLINE_ACRONYM", beamline)
    if endstation is None:
        monkeypatch.delenv("ENDSTATION_ACRONYM", raising=False)
    else:
        monkeypatch.setenv("ENDSTATION_ACRONYM", endstation)

    with patch("redis_json_dict.RedisJSONDict", return_value={}) as mock_rjd:
        nslsii.configure_base(
            user_ns={}, redis_url="localhost", **_configure_base_minimal
        )

    mock_rjd.assert_called_once()
    assert mock_rjd.call_args[1]["prefix"] == expected_prefix


@patch("nslsii.open_redis_client")
def test_configure_base_requires_beamline_env_for_redis(mock_open_rc, monkeypatch):
    """Without BEAMLINE_ACRONYM the metadata prefix is undefined; fail before connecting."""
    monkeypatch.delenv("BEAMLINE_ACRONYM", raising=False)

    with pytest.raises(ValueError, match="BEAMLINE_ACRONYM"):
        nslsii.configure_base(
            user_ns={}, redis_url="localhost", **_configure_base_minimal
        )

    mock_open_rc.assert_not_called()


@patch("nslsii.open_redis_client")
def test_configure_base_passes_redis_db(mock_open_rc, monkeypatch):
    """redis_db should be forwarded to open_redis_client."""
    monkeypatch.setenv("BEAMLINE_ACRONYM", "smi")

    with patch("redis_json_dict.RedisJSONDict", return_value={}):
        nslsii.configure_base(
            user_ns={}, redis_url="localhost", redis_db=5, **_configure_base_minimal
        )

    call_kwargs = mock_open_rc.call_args[1]
    assert call_kwargs["redis_db"] == 5


# ---------------------------------------------------------------------------
# switch_proposal tests
# ---------------------------------------------------------------------------


@pytest.fixture()
def switch_mocks(monkeypatch):
    """Patch all external dependencies of switch_proposal and yield a dict of mocks."""
    # Beamline workstations set these; they would override the test arguments.
    monkeypatch.delenv("BEAMLINE_ACRONYM", raising=False)
    monkeypatch.delenv("ENDSTATION_ACRONYM", raising=False)
    md = {
        "data_sessions_authorized": ["pass-123456"],
        "username": "testuser",
    }
    with (
        patch.object(_sync_mod, "open_redis_client") as mock_open_rc,
        patch.object(_sync_mod, "RedisJSONDict", return_value=md) as mock_rjd,
        patch.object(
            _sync_mod,
            "retrieve_proposals",
            return_value=(
                {
                    "123456": {
                        "proposal_id": "123456",
                        "title": "t",
                        "type": "GU",
                        "users": [],
                    }
                },
                {"123456": "2026-1"},
            ),
        ),
        patch.object(_sync_mod, "get_commissioning_proposals", return_value=[]),
        patch.object(_sync_mod, "get_current_cycle", return_value="2026-1"),
    ):
        yield {"open_redis_client": mock_open_rc, "RedisJSONDict": mock_rjd}


@pytest.mark.parametrize(
    "beamline, endstation, expected_prefix",
    [
        ("SMI", None, "smi-md-"),
        ("SMI", "opls", "smi-opls-md-"),
        ("sst1", None, "sst-md-"),
    ],
)
def test_switch_proposal_redis_prefix(
    switch_mocks, beamline, endstation, expected_prefix
):
    """The metadata prefix is built from the normalized beamline and endstation."""
    switch_proposal(
        123456, beamline=beamline, username="testuser", endstation=endstation
    )

    mock_rjd = switch_mocks["RedisJSONDict"]
    mock_rjd.assert_called_once()
    assert mock_rjd.call_args[1]["prefix"] == expected_prefix


def test_switch_proposal_opens_default_redis_client(switch_mocks):
    """Redis connection settings are no longer passed through switch_proposal."""
    switch_proposal(123456, beamline="SMI", username="testuser")

    switch_mocks["open_redis_client"].assert_called_once_with()


@pytest.mark.parametrize("stored", [b"abcd1234", "abcd1234"])
def test_get_api_key_returns_str(stored):
    """Redis returns bytes unless decoding is on; the key must always be a str."""
    redis_client = MagicMock()
    redis_client.get.return_value = stored

    assert _sync_mod.get_api_key(redis_client, "smi", None) == "abcd1234"


def test_get_api_key_returns_none_when_unset():
    redis_client = MagicMock()
    redis_client.get.return_value = None

    assert _sync_mod.get_api_key(redis_client, "smi", None) is None


@pytest.mark.parametrize(
    "proposal, match",
    [
        ({"instruments": None, "cycles": ["2026-3"]}, "not at this beamline"),
        ({"instruments": ["SMI"], "cycles": None}, "not allocated for the current"),
    ],
)
def test_retrieve_proposals_null_lists_raise_value_error(proposal, match):
    """nsls2api may return null lists; they must fail validation, not TypeError."""
    response = MagicMock()
    response.json.return_value = {"proposal": {"proposal_id": "123456", **proposal}}

    with (
        patch.object(_sync_mod, "get_current_cycle", return_value="2026-3"),
        patch.object(_sync_mod, "get_commissioning_proposals", return_value=[]),
        patch.object(_sync_mod, "facility_api_client") as mock_api,
    ):
        mock_api.get.return_value = response
        with pytest.raises(ValueError, match=match):
            _sync_mod.retrieve_proposals("nsls2", "smi", ["123456"])


@pytest.mark.parametrize(
    "commissioning, proposal_cycles, expected_cycle",
    [
        ([], ["2026-3"], "2026-3"),
        (["123456"], [], "commissioning"),
    ],
)
def test_retrieve_proposals_returns_cycles(commissioning, proposal_cycles, expected_cycle):
    proposal = {"proposal_id": "123456", "instruments": ["SMI"], "cycles": proposal_cycles}
    response = MagicMock()
    response.json.return_value = {"proposal": proposal}

    with (
        patch.object(_sync_mod, "get_current_cycle", return_value="2026-3"),
        patch.object(_sync_mod, "get_commissioning_proposals", return_value=commissioning),
        patch.object(_sync_mod, "facility_api_client") as mock_api,
    ):
        mock_api.get.return_value = response
        proposals, cycles = _sync_mod.retrieve_proposals("nsls2", "smi", ["123456"])

    assert proposals == {"123456": proposal}
    assert cycles == {"123456": expected_cycle}


def test_revoke_active_api_key_clears_unusable_key():
    redis_client = MagicMock()
    tiled_context = MagicMock()
    request = httpx2.Request("GET", "https://tiled.example/auth/apikey")
    tiled_context.which_api_key.side_effect = httpx2.HTTPStatusError(
        "API key is no longer valid",
        request=request,
        response=httpx2.Response(401, request=request),
    )

    with (
        patch.object(_sync_mod, "get_api_key", return_value="expired-key"),
        patch.object(
            _sync_mod, "create_tiled_context", return_value=(tiled_context, None)
        ),
        patch.object(_sync_mod, "revoke_api_key") as mock_revoke_api_key,
        patch.object(_sync_mod, "set_api_key") as mock_set_api_key,
    ):
        _sync_mod.revoke_active_api_key(redis_client, "smi", None)

    mock_set_api_key.assert_called_once_with(redis_client, "smi", None, "")
    mock_revoke_api_key.assert_not_called()
    tiled_context.logout.assert_called_once_with()
    tiled_context.close.assert_called_once_with()


def test_revoke_active_api_key_retains_key_without_revoke_scope():
    redis_client = MagicMock()
    tiled_context = MagicMock()
    request = httpx2.Request("DELETE", "https://tiled.example/auth/apikey")
    response = httpx2.Response(401, request=request)
    error = httpx2.HTTPStatusError(
        "Not enough permissions", request=request, response=response
    )

    with (
        patch.object(_sync_mod, "get_api_key", return_value="under-scoped-key"),
        patch.object(
            _sync_mod, "create_tiled_context", return_value=(tiled_context, None)
        ),
        patch.object(_sync_mod, "revoke_api_key", side_effect=error),
        patch.object(_sync_mod, "set_api_key") as mock_set_api_key,
        pytest.raises(httpx2.HTTPStatusError),
    ):
        _sync_mod.revoke_active_api_key(redis_client, "smi", None)

    tiled_context.which_api_key.assert_called_once_with()
    mock_set_api_key.assert_not_called()
    tiled_context.logout.assert_called_once_with()
    tiled_context.close.assert_called_once_with()


def test_revoke_active_api_key_retains_key_on_server_error():
    redis_client = MagicMock()
    tiled_context = MagicMock()
    request = httpx2.Request("DELETE", "https://tiled.example/auth/apikey")
    response = httpx2.Response(503, request=request)
    error = httpx2.HTTPStatusError(
        "Tiled is unavailable", request=request, response=response
    )

    with (
        patch.object(_sync_mod, "get_api_key", return_value="active-key"),
        patch.object(
            _sync_mod, "create_tiled_context", return_value=(tiled_context, None)
        ),
        patch.object(_sync_mod, "revoke_api_key", side_effect=error),
        patch.object(_sync_mod, "set_api_key") as mock_set_api_key,
        pytest.raises(httpx2.HTTPStatusError),
    ):
        _sync_mod.revoke_active_api_key(redis_client, "smi", None)

    mock_set_api_key.assert_not_called()
    tiled_context.logout.assert_called_once_with()
    tiled_context.close.assert_called_once_with()


def _http_error(status, method="DELETE"):
    request = httpx2.Request(method, "https://tiled.example/auth/apikey")
    return httpx2.HTTPStatusError(
        "error", request=request, response=httpx2.Response(status, request=request)
    )


@pytest.fixture()
def revoke_mocks():
    """Patch revoke_active_api_key's Tiled and Redis access; yield the mocks."""
    tiled_context = MagicMock()
    tiled_context.api_key = "abcdefgh-active-key"
    with (
        patch.object(_sync_mod, "get_api_key", return_value="abcdefgh-active-key"),
        patch.object(
            _sync_mod, "create_tiled_context", return_value=(tiled_context, None)
        ) as mock_create,
        patch.object(_sync_mod, "set_api_key") as mock_set_api_key,
    ):
        yield {
            "context": tiled_context,
            "create_tiled_context": mock_create,
            "set_api_key": mock_set_api_key,
        }


@pytest.mark.parametrize("stored", [None, ""])
def test_revoke_active_api_key_without_stored_key(revoke_mocks, stored):
    redis_client = MagicMock()
    with patch.object(_sync_mod, "get_api_key", return_value=stored):
        _sync_mod.revoke_active_api_key(redis_client, "smi", None)

    revoke_mocks["create_tiled_context"].assert_not_called()
    revoke_mocks["set_api_key"].assert_not_called()


@pytest.mark.parametrize(
    "revoke_error", [None, _http_error(404)], ids=["revoked", "already-revoked"]
)
def test_revoke_active_api_key_clears_revoked_key(revoke_mocks, revoke_error):
    redis_client = MagicMock()
    tiled_context = revoke_mocks["context"]
    tiled_context.revoke_api_key.side_effect = revoke_error

    _sync_mod.revoke_active_api_key(redis_client, "smi", None)

    tiled_context.revoke_api_key.assert_called_once_with("abcdefgh")
    revoke_mocks["set_api_key"].assert_called_once_with(redis_client, "smi", None, "")
    tiled_context.logout.assert_called_once_with()
    tiled_context.close.assert_called_once_with()


@pytest.mark.parametrize(
    "method, error",
    [
        ("which_api_key", httpx2.ConnectError("Tiled is unreachable")),
        ("which_api_key", _http_error(503, "GET")),
        ("revoke_api_key", httpx2.ConnectError("Tiled is unreachable")),
        ("revoke_api_key", httpx2.ReadTimeout("Tiled timed out")),
    ],
    ids=["validate-network", "validate-server", "revoke-network", "revoke-timeout"],
)
def test_revoke_active_api_key_retains_key_on_request_error(
    revoke_mocks, method, error
):
    tiled_context = revoke_mocks["context"]
    getattr(tiled_context, method).side_effect = error

    with pytest.raises(type(error)) as excinfo:
        _sync_mod.revoke_active_api_key(MagicMock(), "smi", None)

    assert excinfo.value is error
    revoke_mocks["set_api_key"].assert_not_called()
    tiled_context.logout.assert_called_once_with()
    tiled_context.close.assert_called_once_with()


@pytest.mark.parametrize(
    "error",
    [_http_error(401, "GET"), httpx2.ConnectError("Tiled is unreachable")],
    ids=["unauthorized", "network"],
)
def test_revoke_active_api_key_retains_key_when_context_fails(revoke_mocks, error):
    revoke_mocks["create_tiled_context"].side_effect = error

    with pytest.raises(type(error)):
        _sync_mod.revoke_active_api_key(MagicMock(), "smi", None)

    revoke_mocks["set_api_key"].assert_not_called()


def test_revoke_active_api_key_propagates_redis_error_after_revocation(revoke_mocks):
    tiled_context = revoke_mocks["context"]
    revoke_mocks["set_api_key"].side_effect = redis.exceptions.ConnectionError()

    with pytest.raises(redis.exceptions.ConnectionError):
        _sync_mod.revoke_active_api_key(MagicMock(), "smi", None)

    tiled_context.revoke_api_key.assert_called_once_with("abcdefgh")
    tiled_context.logout.assert_called_once_with()
    tiled_context.close.assert_called_once_with()


def test_revoke_active_api_key_continues_when_logout_fails(revoke_mocks, capsys):
    redis_client = MagicMock()
    tiled_context = revoke_mocks["context"]
    tiled_context.logout.side_effect = _http_error(502, "GET")

    _sync_mod.revoke_active_api_key(redis_client, "smi", None)

    revoke_mocks["set_api_key"].assert_called_once_with(redis_client, "smi", None, "")
    tiled_context.close.assert_called_once_with()
    assert "Failed to log out of Tiled" in capsys.readouterr().err


def test_revoke_active_api_key_aborts_when_close_fails(revoke_mocks):
    redis_client = MagicMock()
    revoke_mocks["context"].close.side_effect = RuntimeError("close failed")

    with pytest.raises(RuntimeError, match="close failed"):
        _sync_mod.revoke_active_api_key(redis_client, "smi", None)

    # The key was revoked before cleanup failed, so it is already cleared.
    revoke_mocks["set_api_key"].assert_called_once_with(redis_client, "smi", None, "")


# ---------------------------------------------------------------------------
# Credentials on propagated Tiled errors
# ---------------------------------------------------------------------------

BEARER = "Bearer secret-access-token"


def _tiled_error(status):
    """An error as Tiled raises it, for a request sent with a bearer token."""
    request = httpx2.Request(
        "GET", "https://tiled.example/api/v1/auth/whoami",
        headers={"Authorization": BEARER},
    )
    response = httpx2.Response(
        status, request=request, headers={"Content-Type": "text/html"}
    )
    try:
        handle_error(response)
    except Exception as exc:
        return exc
    raise AssertionError("handle_error did not raise")


def _authorization_headers(exc):
    """All Authorization headers on requests kept anywhere on the exception chain."""
    found, stack, seen = [], [exc], set()
    while stack:
        exc = stack.pop()
        if exc is None or id(exc) in seen:
            continue
        seen.add(id(exc))
        response = getattr(exc, "response", None)
        history = response.history if isinstance(response, httpx2.Response) else []
        for obj in (exc, response, *history):
            try:
                request = getattr(obj, "request", None)
            except RuntimeError:
                request = None
            if isinstance(request, httpx2.Request) and "Authorization" in request.headers:
                found.append(request.headers["Authorization"])
        stack += [exc.__cause__, exc.__context__]
    return found


def _error_with_separate_context():
    """An error whose context (a Tiled error) differs from its cause."""
    try:
        try:
            raise _tiled_error(401)
        except Exception:
            raise ValueError("handling failed") from RuntimeError("cause")
    except ValueError as exc:
        return exc


def _error_after_redirect():
    """A Tiled error for a request that followed a same-origin redirect."""
    first = httpx2.Request(
        "GET", "https://tiled.example/a", headers={"Authorization": BEARER}
    )
    redirect = httpx2.Response(307, request=first, headers={"Location": "/b"})
    final = httpx2.Request(
        "GET", "https://tiled.example/b", headers={"Authorization": BEARER}
    )
    response = httpx2.Response(503, request=final, history=[redirect])
    return httpx2.HTTPStatusError("error", request=final, response=response)


def _frames_holding(exc, secret):
    """Names of local variables in the traceback's frames that lead to secret.

    Frames of this test module are skipped.
    """
    found, tb = [], exc.__traceback__
    while tb is not None:
        frame = tb.tb_frame
        if frame.f_code.co_filename == __file__:
            tb = tb.tb_next
            continue
        found += [
            f"{frame.f_code.co_name}.{name}"
            for name, value in frame.f_locals.items()
            if secret in repr(value)
        ]
        tb = tb.tb_next
    return found


@pytest.mark.parametrize(
    "make_error",
    [
        lambda: _tiled_error(401),
        lambda: _tiled_error(503),
        lambda: httpx2.ConnectError(
            "down",
            request=httpx2.Request(
                "GET", "https://tiled.example", headers={"Authorization": BEARER}
            ),
        ),
        _error_with_separate_context,
        _error_after_redirect,
    ],
    ids=[
        "client-error",
        "server-error",
        "network-error",
        "separate-context",
        "redirect-history",
    ],
)
def test_scrub_credentials_removes_authorization(make_error):
    error = make_error()
    assert _authorization_headers(error)

    _sync_mod.scrub_credentials(error)

    assert _authorization_headers(error) == []


@pytest.mark.parametrize(
    "error",
    [httpx2.ConnectError("no request"), KeyboardInterrupt(), ValueError("x")],
    ids=["no-request", "keyboard-interrupt", "not-http"],
)
def test_scrub_credentials_ignores_errors_without_requests(error):
    _sync_mod.scrub_credentials(error)


def test_create_tiled_context_scrubs_credentials_from_whoami_error(monkeypatch):
    """A failed whoami() after login must not carry the bearer token."""
    monkeypatch.delenv("TILED_API_KEY", raising=False)
    spec = MagicMock(provider="entra", extra_scopes=[], confirmation_message=None)
    tiled_context = MagicMock()
    tiled_context.server_info.authentication.providers = [spec]
    tiled_context.whoami.side_effect = _tiled_error(401)

    with (
        patch.object(
            _sync_mod.Context, "from_any_uri", return_value=(tiled_context, None)
        ),
        patch.object(_sync_mod, "device_code_grant", return_value={}),
        pytest.raises(httpx2.HTTPStatusError) as excinfo,
    ):
        _sync_mod.create_tiled_context()

    assert excinfo.value.response.status_code == 401
    assert _authorization_headers(excinfo.value) == []
    tiled_context.logout.assert_called_once_with()
    tiled_context.close.assert_called_once_with()


def test_sync_experiment_scrubs_credentials_from_create_api_key_error(monkeypatch):
    """A failed API key creation must not carry the bearer token."""
    monkeypatch.delenv("BEAMLINE_ACRONYM", raising=False)
    monkeypatch.delenv("ENDSTATION_ACRONYM", raising=False)
    tiled_context = MagicMock()
    tiled_context.create_api_key.side_effect = _tiled_error(401)

    with (
        patch.object(_sync_mod, "open_redis_client"),
        patch.object(
            _sync_mod, "create_tiled_context", return_value=(tiled_context, "user")
        ),
        patch.object(_sync_mod, "proposals_can_be_authorized", return_value=True),
        patch.object(
            _sync_mod,
            "retrieve_proposals",
            return_value=({"123456": {}}, {"123456": "2026-3"}),
        ),
        patch.object(_sync_mod, "unsync_experiment"),
        patch.object(_sync_mod, "set_api_key") as mock_set_api_key,
        pytest.raises(httpx2.HTTPStatusError) as excinfo,
    ):
        _sync_mod.sync_experiment([123456], beamline="smi")

    assert excinfo.value.response.status_code == 401
    assert _authorization_headers(excinfo.value) == []
    mock_set_api_key.assert_not_called()
    tiled_context.logout.assert_called_once_with()
    tiled_context.close.assert_called_once_with()


# ---------------------------------------------------------------------------
# unsync_experiment: clear the metadata before revoking the API key
# ---------------------------------------------------------------------------


@pytest.fixture()
def unsync_mocks(monkeypatch):
    """Run unsync_experiment against an in-memory metadata dict and a mock Tiled.

    The real revoke_active_api_key runs; only its Redis and Tiled access is
    patched, so the stored key is checked through set_api_key.
    """
    monkeypatch.delenv("BEAMLINE_ACRONYM", raising=False)
    monkeypatch.delenv("ENDSTATION_ACRONYM", raising=False)
    md = {
        "data_sessions_authorized": ["pass-123456", "pass-654321"],
        "data_session": "pass-123456",
        "cycle": "2026-3",
        "username": "testuser",
        "start_datetime": "2026-12-17T12:00:00",
        "tiled_access_tags": ["pass-123456"],
        "proposal": {"proposal_id": "123456", "title": "t", "type": "GU", "pi_name": "p"},
    }
    tiled_context = MagicMock()
    tiled_context.api_key = "abcdefgh-active-key"
    md_at_revoke = []
    real_revoke = _sync_mod.revoke_active_api_key

    def record_md_and_revoke(*args, **kwargs):
        md_at_revoke.append(dict(md))
        return real_revoke(*args, **kwargs)

    with (
        patch.object(_sync_mod, "open_redis_client"),
        patch.object(_sync_mod, "RedisJSONDict", return_value=md),
        patch.object(_sync_mod, "get_api_key", return_value="abcdefgh-active-key"),
        patch.object(
            _sync_mod, "create_tiled_context", return_value=(tiled_context, None)
        ),
        patch.object(_sync_mod, "set_api_key") as mock_set_api_key,
        patch.object(
            _sync_mod, "revoke_active_api_key", side_effect=record_md_and_revoke
        ),
    ):
        yield {
            "md": md,
            "context": tiled_context,
            "set_api_key": mock_set_api_key,
            "md_at_revoke": md_at_revoke,
        }


def _assert_unsynced(md):
    assert "data_session" not in md
    assert "cycle" not in md
    assert md["data_sessions_authorized"] == []
    assert md["tiled_access_tags"] == []
    assert md["username"] == ""


def test_unsync_experiment_clears_metadata_when_revocation_fails(unsync_mocks, capsys):
    """A Tiled outage must not leave acquisition enabled."""
    error = httpx2.ConnectError("Tiled is unreachable")
    unsync_mocks["context"].which_api_key.side_effect = error

    with pytest.raises(httpx2.ConnectError) as excinfo:
        _sync_mod.unsync_experiment(beamline="smi")

    assert excinfo.value is error
    # The metadata was already cleared when revocation was attempted.
    assert len(unsync_mocks["md_at_revoke"]) == 1
    _assert_unsynced(unsync_mocks["md_at_revoke"][0])
    _assert_unsynced(unsync_mocks["md"])
    # The key is retained for a later retry.
    unsync_mocks["set_api_key"].assert_not_called()
    out = capsys.readouterr().out
    assert "could not be revoked" in out
    assert "Deactivated experiment" not in out


def test_unsync_experiment_retry_revokes_key(unsync_mocks, capsys):
    """Re-running unsync after a failed revocation completes it."""
    tiled_context = unsync_mocks["context"]
    tiled_context.which_api_key.side_effect = httpx2.ConnectError("Tiled is unreachable")
    with pytest.raises(httpx2.ConnectError):
        _sync_mod.unsync_experiment(beamline="smi")
    capsys.readouterr()

    # Each run creates a new context; the first run's cleanup cleared this one's key.
    tiled_context.api_key = "abcdefgh-active-key"
    tiled_context.which_api_key.side_effect = None
    _sync_mod.unsync_experiment(beamline="smi")

    assert len(unsync_mocks["md_at_revoke"]) == 2
    tiled_context.revoke_api_key.assert_called_once_with("abcdefgh")
    unsync_mocks["set_api_key"].assert_called_once_with(ANY, "smi", None, "")
    _assert_unsynced(unsync_mocks["md"])
    out = capsys.readouterr().out
    assert "could not be revoked" not in out
    assert "Deactivated experiment" in out


# ---------------------------------------------------------------------------
# sync_experiment: unsync the current experiment before rotating the API key
# ---------------------------------------------------------------------------


def _active_md():
    return {
        "data_sessions_authorized": ["pass-123456"],
        "data_session": "pass-123456",
        "cycle": "2026-3",
        "username": "previoususer",
        "start_datetime": "2026-12-17T12:00:00",
        "tiled_access_tags": ["pass-123456"],
        "proposal": {"proposal_id": "123456", "title": "t", "type": "GU", "pi_name": "p"},
    }


class _MetadataFailingOnActivation(dict):
    """In-memory metadata whose write of a new active experiment fails."""

    def update(self, d):
        if "data_session" in d:
            raise redis.exceptions.ConnectionError("Redis went away")
        super().update(d)


@pytest.fixture()
def sync_mocks(monkeypatch):
    """Patch sync_experiment's Tiled, nsls2api and Redis access; the real unsync runs."""
    monkeypatch.delenv("BEAMLINE_ACRONYM", raising=False)
    monkeypatch.delenv("ENDSTATION_ACRONYM", raising=False)
    tiled_context = MagicMock()
    tiled_context.create_api_key.return_value = {"secret": "newsecret-key"}
    mocks = {"context": tiled_context, "md": _active_md()}
    with (
        patch.object(_sync_mod, "open_redis_client"),
        patch.object(_sync_mod, "RedisJSONDict", side_effect=lambda **kw: mocks["md"]),
        patch.object(
            _sync_mod, "create_tiled_context", return_value=(tiled_context, "testuser")
        ),
        patch.object(
            _sync_mod, "proposals_can_be_authorized", return_value=True
        ) as mock_can_authorize,
        patch.object(
            _sync_mod,
            "retrieve_proposals",
            return_value=({"654321": {"proposal_id": "654321"}}, {"654321": "2026-3"}),
        ),
        # No stored key, so unsync has nothing to revoke.
        patch.object(_sync_mod, "get_api_key", return_value=None),
        patch.object(_sync_mod, "set_api_key") as mock_set_api_key,
    ):
        mocks["can_authorize"] = mock_can_authorize
        mocks["set_api_key"] = mock_set_api_key
        yield mocks


def test_sync_experiment_activates_new_experiment(sync_mocks):
    _sync_mod.sync_experiment([654321], beamline="smi")

    md = sync_mocks["md"]
    assert md["data_session"] == "pass-654321"
    assert md["data_sessions_authorized"] == ["pass-654321"]
    assert md["username"] == "testuser"
    sync_mocks["set_api_key"].assert_called_once_with(ANY, "smi", None, "newsecret-key")


@pytest.mark.parametrize(
    "failure", ["create-key", "store-key", "write-metadata"]
)
def test_sync_experiment_leaves_acquisition_disabled_on_failure(sync_mocks, failure):
    """A failure after validation must not leave the old experiment active."""
    if failure == "create-key":
        sync_mocks["context"].create_api_key.side_effect = _tiled_error(503)
        expected = httpx2.HTTPStatusError
    elif failure == "store-key":
        sync_mocks["set_api_key"].side_effect = redis.exceptions.ConnectionError()
        expected = redis.exceptions.ConnectionError
    else:
        sync_mocks["md"] = _MetadataFailingOnActivation(_active_md())
        expected = redis.exceptions.ConnectionError

    with pytest.raises(expected) as excinfo:
        _sync_mod.sync_experiment([654321], beamline="smi")

    _assert_unsynced(sync_mocks["md"])
    assert _frames_holding(excinfo.value, "newsecret-key") == []


def test_sync_experiment_keeps_experiment_when_validation_fails(sync_mocks):
    sync_mocks["can_authorize"].return_value = False

    with pytest.raises(ValueError, match="do not have permissions"):
        _sync_mod.sync_experiment([654321], beamline="smi")

    assert sync_mocks["md"] == _active_md()
    sync_mocks["set_api_key"].assert_not_called()
