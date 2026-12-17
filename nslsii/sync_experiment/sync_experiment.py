import argparse
import importlib.metadata
import httpx2
import logging
import os
import re
import socket
import sys
import traceback

from datetime import datetime
from pathlib import Path
from redis_json_dict import RedisJSONDict
from tiled.client.context import Context, device_code_grant, identity_provider_input

from nslsii.utils import (
    get_beamline_env,
    md_redis_prefix,
    normalize_beamline,
    open_redis_client,
)


logger = logging.getLogger(__name__)

facility_api_client = httpx2.Client(base_url="https://api.nsls2.bnl.gov")
TILED_URI = "https://tiled.nsls2.bnl.gov"
# Kept apart from Tiled's default cache dir to avoid overlap
TILED_CACHE_DIR = Path.home() / ".cache" / "sync-experiment" / "tiled"
# Kept apart from the metadata in db 0
APIKEY_REDIS_DB = 14


def sync_experiment(
    proposal_ids: list[int | str],
    activate_id: int | str | None = None,
    facility: str = "nsls2",
    beamline: str | None = None,
    endstation: str | None = None,
    verbose: bool = False,
) -> RedisJSONDict:
    """Sync a new experiment (proposal) at the beamline.
    Authorizes the requested proposals, and activates one of them.

    Parameters
    ----------
    proposal_ids : list[int or str]
        the list of proposal IDs to authorize
    activate_id : int or str (optional)
        the ID number of the proposal to activate (defaults to the first proposal in proposal_ids)
    facility : str (optional)
        the facility that the beamline belongs to (defaults to "nsls2")
    beamline : str or None (optional)
        the TLA of the beamline from which the experiment is running, not case-sensitive
    endstation : str or None (optional)
        the endstation at the beamline from which the experiment is running, not case-sensitive
    verbose : bool (optional)
        turn on verbose printing

    Returns
    -------
    md : RedisJSONDict
        The updated metadata dictionary
    """
    env_beamline, env_endstation = get_beamline_env()
    beamline = beamline or env_beamline
    endstation = endstation or env_endstation
    proposal_ids = [str(proposal_id) for proposal_id in proposal_ids]
    if not proposal_ids:
        raise ValueError("At least one proposal ID must be provided.")
    activate_proposal = activate_id if activate_id is not None else proposal_ids[0]
    activate_proposal = str(activate_proposal)

    if not beamline:
        raise ValueError(
            "No beamline provided! Please provide a beamline argument, "
            "or set the 'BEAMLINE_ACRONYM' environment variable."
        )
    for proposal_id in proposal_ids:
        if not re.fullmatch(r"^\d{6}$", proposal_id):
            raise ValueError(
                f"Provided proposal ID '{proposal_id}' is not valid.\n"
                f"A proposal ID must be a 6 character integer."
            )
    if activate_proposal not in proposal_ids:
        raise ValueError("Cannot activate a proposal which is not being authorized.")

    beamline = beamline.lower()
    if endstation:
        endstation = endstation.lower()
    normalized_beamline = normalize_beamline(beamline)

    apikey_redis_client = open_redis_client(redis_db=APIKEY_REDIS_DB)

    print(f"\nWelcome to the {beamline.upper()} beamline at {facility.upper()}!\n")
    if endstation:
        print(f"This is the {endstation.upper()} endstation.\n")
    print(
        f"Attempting to sync experiment for proposal ID(s) {(', ').join(proposal_ids)}.\n"
    )
    print("Please log in to Tiled with your BNL credentials.")

    tiled_context, username = create_tiled_context()

    try:
        data_sessions = {"pass-" + proposal_id for proposal_id in proposal_ids}
        if not proposals_can_be_authorized(username, facility, beamline, data_sessions):
            raise ValueError(
                f"You do not have permissions to authorize all proposal IDs: {', '.join(proposal_ids)}"
            )
        proposals, cycles = retrieve_proposals(facility, beamline, proposal_ids)
        # Acquisition stays off if anything below fails.
        unsync_experiment(facility, beamline, endstation, verbose)
        # The secret is passed on directly, so no local variable keeps it.
        set_api_key(
            apikey_redis_client,
            normalized_beamline,
            endstation,
            create_api_key(tiled_context, data_sessions, normalized_beamline)["secret"],
        )
    except BaseException as exc:
        # Don't leave the new key or tokens reachable from the traceback.
        traceback.clear_frames(exc.__traceback__)
        scrub_credentials(exc)
        raise
    finally:
        close_tiled_context(tiled_context)

    md_redis_client = open_redis_client()

    if verbose:
        print(f"Redis connection info: {md_redis_client.client().connection}")

    md = RedisJSONDict(
        redis_client=md_redis_client, prefix=md_redis_prefix(beamline, endstation)
    )

    activate_session = "pass-" + activate_proposal
    proposal = proposals[activate_proposal]

    users = proposal.pop("users", None) or []
    pi_name = ""
    for user in users:
        if user.get("is_pi"):
            pi_name = (
                f"{user.get('first_name', '')} {user.get('last_name', '')}".strip()
            )
    new_md = {
        "data_sessions_authorized": sorted(list(data_sessions)),
        "data_session": activate_session,  # e.g. "pass-123456"
        "username": username,
        "start_datetime": datetime.now().isoformat(),
        # tiled-access-tags used by bluesky-tiled-writer, not saved to metadata
        "tiled_access_tags": [activate_session],
        "cycle": cycles[activate_proposal],
        "proposal": {
            "proposal_id": proposal.get("proposal_id"),
            "title": proposal.get("title"),
            "type": proposal.get("type"),
            "pi_name": pi_name,
        },
    }
    # One MULTI/EXEC transaction, so a failure can't leave a partial update
    md.update(new_md)

    print(
        f"Authorized experiments with data sessions {', '.join(new_md['data_sessions_authorized'])}\n"
    )
    print(
        f"Activated experiment with data session {new_md['data_session']} by {new_md['username']}."
    )
    logger.info(
        "Synced experiment at beamline %s, endstation %s: authorized %s, "
        "activated %s, by %s.",
        beamline,
        endstation,
        ", ".join(new_md["data_sessions_authorized"]),
        new_md["data_session"],
        new_md["username"],
    )

    if verbose:
        print(md)

    return md


def unsync_experiment(
    facility: str = "nsls2",
    beamline: str | None = None,
    endstation: str | None = None,
    verbose: bool = False,
) -> RedisJSONDict:
    """Unsync the currently active experiment (proposal) at the beamline.
    Also deauthorizes all currently authorized proposals.

    Parameters
    ----------
    facility : str (optional)
        the facility that the beamline belongs to (defaults to "nsls2")
    beamline : str or None (optional)
        the TLA of the beamline from which the experiment is running, not case-sensitive
    endstation : str or None (optional)
        the endstation at the beamline from which the experiment is running, not case-sensitive
    verbose : bool (optional)
        turn on verbose printing

    Returns
    -------
    md : RedisJSONDict
        The updated metadata dictionary
    """
    env_beamline, env_endstation = get_beamline_env()
    beamline = beamline or env_beamline
    endstation = endstation or env_endstation

    if not beamline:
        raise ValueError(
            "No beamline provided! Please provide a beamline argument, "
            "or set the 'BEAMLINE_ACRONYM' environment variable."
        )

    beamline = beamline.lower()
    if endstation:
        endstation = endstation.lower()
    normalized_beamline = normalize_beamline(beamline)
    apikey_redis_client = open_redis_client(redis_db=APIKEY_REDIS_DB)

    md_redis_client = open_redis_client()

    if verbose:
        print(f"Redis connection info: {md_redis_client.client().connection}")

    md = RedisJSONDict(
        redis_client=md_redis_client, prefix=md_redis_prefix(beamline, endstation)
    )

    data_sessions_deauthorized = md.get("data_sessions_authorized") or [
        "<no authorized data sessions>"
    ]
    data_session = md.get("data_session") or "<no active data session>"
    username = md.get("username") or "<no current username>"
    # data_session and cycle are removed rather than blanked,
    # so that path providers refuse to acquire. Removed first, so a
    # failure in the update below still leaves acquisition refused.
    md.pop("data_session", None)
    md.pop("cycle", None)
    md.update(
        {
            "data_sessions_authorized": list(),
            "username": "",
            "start_datetime": "",
            "tiled_access_tags": list(),
            "proposal": {
                "proposal_id": "",
                "title": "",
                "type": "",
                "pi_name": "",
            },
        }
    )

    # Revoked after the metadata is cleared, so a Tiled outage can't leave
    # acquisition enabled.
    try:
        revoke_active_api_key(apikey_redis_client, normalized_beamline, endstation)
    except Exception:
        message = (
            "Experiment unsynced, but the Tiled API key could not be revoked. "
            "Re-run 'sync-experiment --unsync' when Tiled is available."
        )
        print(message)
        logger.warning(message)
        raise

    print(
        f"Deauthorized experiments with data sessions {', '.join(data_sessions_deauthorized)}\n"
    )
    print(f"Deactivated experiment with data session {data_session} by {username}.")
    logger.info(
        "Unsynced experiment at beamline %s, endstation %s: deauthorized %s, "
        "deactivated %s, by %s.",
        beamline,
        endstation,
        ", ".join(data_sessions_deauthorized),
        data_session,
        username,
    )

    if verbose:
        print(md)

    return md


def switch_proposal(
    proposal_id: int | str,
    username: str | None = None,
    facility: str = "nsls2",
    beamline: str | None = None,
    endstation: str | None = None,
    verbose: bool = False,
) -> RedisJSONDict:
    """Switch the active experiment (proposal) at the beamline.

    Parameters
    ----------
    proposal_id : int or str
        the ID number of the proposal to activate
    username : str or None (optional)
        the current user's username - will prompt if not provided.
    facility : str (optional)
        the facility that the beamline belongs to (defaults to "nsls2")
    beamline : str or None (optional)
        the TLA of the beamline from which the experiment is running, not case-sensitive
    endstation : str or None (optional)
        the endstation at the beamline from which the experiment is running, not case-sensitive
    verbose : bool (optional)
        turn on verbose printing

    Returns
    -------
    md : RedisJSONDict
        The updated metadata dictionary
    """
    env_beamline, env_endstation = get_beamline_env()
    beamline = beamline or env_beamline
    endstation = endstation or env_endstation

    if not beamline:
        raise ValueError(
            "No beamline provided! Please provide a beamline argument, "
            "or set the 'BEAMLINE_ACRONYM' environment variable."
        )

    beamline = beamline.lower()
    if endstation:
        endstation = endstation.lower()
    username = username or input("Enter your username: ")

    md_redis_client = open_redis_client()

    if verbose:
        print(f"Redis connection info: {md_redis_client.client().connection}")

    md = RedisJSONDict(
        redis_client=md_redis_client, prefix=md_redis_prefix(beamline, endstation)
    )

    activate_proposal = str(proposal_id)
    activate_session = "pass-" + activate_proposal
    data_sessions_authorized = md.get("data_sessions_authorized")
    if not data_sessions_authorized:
        raise ValueError(
            "There are no currently authorized data sessions (proposals).\n"
            "Please run sync-experiment before attempting to switch the active proposal."
        )
    if not username == md.get("username"):
        raise ValueError(
            "The currently authorized data sessions (proposals) were authorized by a different user.\n"
            "Please re-run sync-experiment to authorize as the intended user."
        )
    if activate_session not in data_sessions_authorized:
        raise ValueError(
            f"Cannot switch to proposal which has not been authorized.\n"
            f"The authorized data sessions are: {', '.join(data_sessions_authorized)}\n"
            f"To authorize different proposals, re-run sync-experiment."
        )

    proposals, cycles = retrieve_proposals(facility, beamline, [activate_proposal])
    proposal = proposals[activate_proposal]

    users = proposal.pop("users", None) or []
    pi_name = ""
    for user in users:
        if user.get("is_pi"):
            pi_name = (
                f"{user.get('first_name', '')} {user.get('last_name', '')}".strip()
            )
    new_md = {
        "data_session": activate_session,  # e.g. "pass-123456"
        "username": username,
        "start_datetime": datetime.now().isoformat(),
        # tiled-access-tags used by bluesky-tiled-writer, not saved to metadata
        "tiled_access_tags": [activate_session],
        "cycle": cycles[activate_proposal],
        "proposal": {
            "proposal_id": proposal.get("proposal_id"),
            "title": proposal.get("title"),
            "type": proposal.get("type"),
            "pi_name": pi_name,
        },
    }
    # One MULTI/EXEC transaction, so a failure can't leave a partial update
    md.update(new_md)

    print(
        f"Switched to experiment with data session {new_md['data_session']} by {new_md['username']}."
    )
    logger.info(
        "Switched experiment at beamline %s, endstation %s: activated %s, by %s.",
        beamline,
        endstation,
        new_md["data_session"],
        new_md["username"],
    )

    if verbose:
        print(md)

    return md


def create_tiled_context(api_key=None):
    """
    Create a new Tiled context and authenticate.

    Instantiates a new context for the NSLS-II Tiled server,
    selects an AuthN provider, attempts to retrieve tokens via
    device_code_grant, then optionally prints a confirmation message
    and authenticates the context.

    If an api key is provided, the context is returned with that api key
    attached, and further authentication is skipped.

    """
    if api_key is None and "TILED_API_KEY" in os.environ:
        raise RuntimeError(
            "The TILED_API_KEY environment variable is set in this session. "
            "Unset it, or run sync-experiment from a shell terminal instead."
        )

    # Tiled reads TILED_CACHE_DIR when the Context is created.
    previous_cache_dir = os.environ.get("TILED_CACHE_DIR")
    os.environ["TILED_CACHE_DIR"] = str(TILED_CACHE_DIR)
    try:
        context, _ = Context.from_any_uri(TILED_URI, api_key=api_key)
    finally:
        if previous_cache_dir is None:
            del os.environ["TILED_CACHE_DIR"]
        else:
            os.environ["TILED_CACHE_DIR"] = previous_cache_dir

    if api_key:
        # the provider is not specified so no username is returned
        return context, None

    try:
        providers = context.server_info.authentication.providers
        http_client = context.http_client
        if len(providers) == 1:
            # There is only one choice, so no need to prompt the user.
            spec = providers[0]
        else:
            spec = identity_provider_input(providers)
        auth_endpoint = spec.links["auth_endpoint"]
        provider = spec.provider
        client_id = spec.links.get("client_id")
        token_endpoint = spec.links.get("token_endpoint")
        oauth2_spec = True if client_id and token_endpoint else False

        # Display link and access code, and try to open web browser.
        # Block while polling the server awaiting confirmation of authorization.
        scopes = " ".join(
            sorted({"openid", "offline_access"} | set(spec.extra_scopes or []))
        )
        tokens = device_code_grant(
            http_client, auth_endpoint, client_id, token_endpoint, scopes,
        )

        confirmation_message = spec.confirmation_message
        if confirmation_message:
            username = "external user" if oauth2_spec else tokens["identity"]["id"]
            print(confirmation_message.format(id=username))

        # Tiled sets these only for single-provider servers; logout and refresh use them.
        context.client_id = client_id if oauth2_spec else None
        context.scopes = scopes
        context.configure_auth(tokens, remember_me=False)

        for identity in context.whoami()["identities"]:
            if identity["provider"] == provider:
                username = identity["id"]
                break
        else:
            raise RuntimeError(
                f"No identity found from provider '{provider}'."
            )
    except BaseException as exc:
        # The caller never receives the context, so clean it up here.
        try:
            close_tiled_context(context)
        finally:
            # Don't leave tokens reachable from the traceback, e.g. in IPython.
            tokens = None
            traceback.clear_frames(exc.__traceback__)
            scrub_credentials(exc)
        raise

    return context, username


def close_tiled_context(tiled_context):
    """
    Log out of the Tiled context, if logged in, and close it.

    A failed logout is reported rather than raised, so that it does not
    replace an exception that is already being handled. The tokens are
    dropped from memory either way.
    """
    tiled_context.api_key = None
    try:
        tiled_context.logout()
    except Exception as exc:
        error = redact_tokens(repr(exc))
        print(f"WARNING: Failed to log out of Tiled: {error}", file=sys.stderr)
        logger.warning("Failed to log out of Tiled: %s", error)
    finally:
        tiled_context.http_client.auth = None
        tiled_context.close()


# Tiled's logout errors include the request URL, with the ID token in id_token_hint.
_TOKEN_PARAM = re.compile(r"([?&][^=&\s]*token[^=&\s]*=)[^&\s'\"]+", re.IGNORECASE)


def redact_tokens(text):
    return _TOKEN_PARAM.sub(r"\1<redacted>", text)


def scrub_credentials(exc):
    """
    Remove the Authorization header from HTTP requests kept on an exception,
    its causes and contexts, and any redirects before the final response.
    The original exception is otherwise left unchanged.
    """
    stack, seen = [exc], set()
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
            except RuntimeError:  # httpx2 raises this when no request is set
                request = None
            if isinstance(request, httpx2.Request):
                request.headers.pop("Authorization", None)
        stack += [exc.__cause__, exc.__context__]


def create_api_key(tiled_context, data_sessions, beamline):
    access_tags = [data_session for data_session in data_sessions]
    access_tags.append("public")
    scopes = ["read:data", "read:metadata", "revoke:apikeys"]
    expires_in = "7d"
    hostname = socket.gethostname()
    note = f"Auto-generated by sync-experiment from {hostname}"

    if expires_in and expires_in.isdigit():
        expires_in = int(expires_in)
    info = tiled_context.create_api_key(
        access_tags=access_tags, scopes=scopes, expires_in=expires_in, note=note
    )
    return info


def revoke_api_key(tiled_context):
    api_key = getattr(tiled_context, "api_key", None)
    if not api_key:
        raise ValueError("No API key attached to Tiled context. No API key to revoke.")
    first_eight = api_key[:8]
    tiled_context.revoke_api_key(first_eight)


def revoke_active_api_key(redis_client, beamline, endstation):
    api_key = get_api_key(redis_client, beamline, endstation)
    if not api_key:
        return

    tiled_context, _ = create_tiled_context(api_key=api_key)

    try:
        # Creating the context does not send the key, so an invalid or expired
        # key is first rejected here. Validity is checked separately because
        # Tiled also uses 401 for missing scopes.
        try:
            tiled_context.which_api_key()
        except httpx2.HTTPStatusError as exc:
            if exc.response.status_code == httpx2.codes.UNAUTHORIZED:
                set_api_key(redis_client, beamline, endstation, "")
                logger.info("Cleared invalid or expired Tiled API key.")
                return
            raise

        try:
            revoke_api_key(tiled_context)
        except httpx2.HTTPStatusError as exc:
            # A 404 is already revoked; other failures may leave a valid key.
            if exc.response.status_code != httpx2.codes.NOT_FOUND:
                raise

        # A successful revocation or 404 means the key is unusable.
        set_api_key(redis_client, beamline, endstation, "")
        logger.info("Revoked and cleared the previous Tiled API key.")
    except BaseException as exc:
        scrub_credentials(exc)
        raise
    finally:
        close_tiled_context(tiled_context)


def set_api_key(redis_client, beamline, endstation, api_key):
    """
    Use to set the active API key in Redis.

    The active API key is stored in Redis db APIKEY_REDIS_DB with key:
    <beamline tla>-<endstation acronym>-tiled-apikey

    """
    redis_key = (
        f"{beamline}-{endstation}-tiled-apikey"
        if endstation else f"{beamline}-tiled-apikey"
    )
    redis_client.set(f"{redis_key}", api_key)


def get_api_key(redis_client, beamline, endstation):
    """
    Use to get the active API key in Redis.

    The active API key is stored in Redis db APIKEY_REDIS_DB with key:
    <beamline tla>-<endstation acronym>-tiled-apikey

    """
    redis_key = (
        f"{beamline}-{endstation}-tiled-apikey"
        if endstation else f"{beamline}-tiled-apikey"
    )
    api_key = redis_client.get(f"{redis_key}")
    # Redis returns bytes unless the client decodes responses; Tiled needs a str.
    if isinstance(api_key, bytes):
        api_key = api_key.decode()

    return api_key


def get_current_cycle(facility):
    cycle_response = facility_api_client.get(f"/v1/facility/{facility}/cycles/current")
    cycle_response.raise_for_status()
    cycle = cycle_response.json()["cycle"]
    return cycle


def get_commissioning_proposals(facility, beamline):
    proposals_response = facility_api_client.get(
        f"/v1/proposals/commissioning?beamline={beamline}&facility={facility}"
    )
    proposals_response.raise_for_status()
    commissioning_proposals = proposals_response.json()["commissioning_proposals"]
    return commissioning_proposals


def proposals_can_be_authorized(username, facility, beamline, data_sessions):
    """
    Check that the user can authorize the requested proposals,
    given their data_sessions.

    Activation will be allowed if the user has facility or
    beamline "all access", or is listed on all of the proposals.

    Note: for this check to be effective, each proposal also
          needs to be checked to ensure that the beamline matches
          on the requested proposals.
          This must be done in a subsequent validation step.
          Otherwise, access could be granted to the wrong proposals.
    """
    user_access_response = facility_api_client.get(f"/v1/data-session/{username}")
    user_access_response.raise_for_status()
    user_access = user_access_response.json()

    can_authorize = (
        facility.lower() in user_access["facility_all_access"]
        or beamline.lower() in user_access["beamline_all_access"]
        or all(
            data_session in user_access["data_sessions"]
            for data_session in data_sessions
        )
    )
    return can_authorize


def retrieve_proposals(facility, beamline, proposal_ids):
    """
    Retrieve the data for the proposals that are being authorized.
    This is also a validation step, ensuring that all the
    requested proposals match the beamline.
    ***Without this validation, access could be granted to the wrong proposals.***

    In the future, this should also match proposals by facility as well.

    If multiple proposals are to be authorized, they must all be allocated
    for the same (current) cycle. For commissioning proposals, only one proposal
    can be authorized at a time.
    """
    current_cycle = get_current_cycle(facility)
    commissioning_proposals = get_commissioning_proposals(facility, beamline)
    num_proposals = len(proposal_ids)
    proposals = {}
    cycles = {}
    for proposal_id in proposal_ids:
        proposal_response = facility_api_client.get(f"/v1/proposal/{proposal_id}")
        proposal_response.raise_for_status()
        proposal = proposal_response.json()["proposal"]
        # nsls2api allows these lists to be null; treat null as empty.
        instruments = proposal.get("instruments") or []
        proposal_cycles = proposal.get("cycles") or []
        if beamline.upper() not in instruments:
            raise ValueError(
                f"Proposal {proposal_id} is not at this beamline ({beamline.upper()}). "
                f"This proposal is at the following beamline(s): {', '.join(instruments) or '<none>'}."
            )
        is_commissioning_proposal = proposal_id in commissioning_proposals
        if num_proposals > 1 and is_commissioning_proposal:
            raise ValueError(
                "Cannot authorize multiple experiments alongside a commissioning proposal. "
                f"Proposal {proposal_id} is a commissioning proposal."
            )
        if not is_commissioning_proposal and current_cycle not in proposal_cycles:
            raise ValueError(
                f"Proposal {proposal_id} is not allocated for the current {facility.upper()} cycle ({current_cycle})."
            )
        proposals[proposal_id] = proposal
        cycles[proposal_id] = (
            "commissioning" if is_commissioning_proposal else current_cycle
        )

    return proposals, cycles


def main():
    # Used by the `sync-experiment` command

    # Never authenticate to Tiled with the caller's own API key.
    if "TILED_API_KEY" in os.environ:
        del os.environ["TILED_API_KEY"]

    # The prints are the command's output. Without this, warnings would be
    # repeated on stderr by logging's last-resort handler.
    logger.addHandler(logging.NullHandler())

    parser = argparse.ArgumentParser(
        description="Activate an experiment (proposal) - requires authentication"
    )
    parser.add_argument(
        "-f",
        "--facility",
        dest="facility",
        type=str,
        help="The facility for the experiment (e.g. NSLS2)",
        required=False,
        default="nsls2",
    )
    parser.add_argument(
        "-b",
        "--beamline",
        dest="beamline",
        type=str,
        help="The beamline for the experiment (e.g. CHX)",
        required=False,
    )
    parser.add_argument(
        "-e",
        "--endstation",
        dest="endstation",
        type=str,
        help="The beamline endstation for the experiment, if applicable",
        required=False,
    )

    # Mutually exclusive modes: sync (proposals+activate), switch, unsync
    modes_group = parser.add_mutually_exclusive_group(required=True)

    modes_group.add_argument(
        "-p",
        "--proposals",
        dest="proposals",
        nargs="+",
        type=int,
        help="The proposal ID(s) to authorize for the experiment",
    )
    parser.add_argument(
        "-a",
        "--activate",
        dest="activate",
        type=int,
        help="The ID of the proposal to activate, defaults to the first in the proposals list.",
        required=False,
    )
    modes_group.add_argument(
        "-s",
        "--switch",
        dest="switch",
        type=int,
        help="Switch the active proposal to this ID. The proposal must already be authorized.",
    )
    modes_group.add_argument(
        "-u",
        "--unsync",
        dest="unsync",
        help="Unsync experiment - deauthorize all proposals and deactivate the experiment.",
        action="store_true",
    )
    parser.add_argument(
        "-V",
        "--version",
        action="version",
        version=f"%(prog)s {importlib.metadata.version('nslsii')}",
    )
    parser.add_argument("-v", "--verbose", action=argparse.BooleanOptionalAction)
    args = parser.parse_args()

    if args.activate is not None and args.proposals is None:
        parser.error("--activate can only be used when --proposals is provided")

    if args.unsync:
        unsync_experiment(
            facility=args.facility,
            beamline=args.beamline,
            endstation=args.endstation,
            verbose=args.verbose,
        )
    elif args.switch is not None:
        switch_proposal(
            facility=args.facility,
            beamline=args.beamline,
            endstation=args.endstation,
            proposal_id=args.switch,
            verbose=args.verbose,
        )
    else:
        sync_experiment(
            facility=args.facility,
            beamline=args.beamline,
            endstation=args.endstation,
            proposal_ids=args.proposals,
            activate_id=args.activate,
            verbose=args.verbose,
        )
