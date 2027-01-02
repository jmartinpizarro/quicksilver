"""Read your character's skills and standings, and work out your real market fees.

Usage: character.py [DIR]   (writes DIR/character.json, default: data)

The first run asks for the Client ID of your EVE application and opens the browser
to log in. Access is read-only. The login is stored in ~/.config/quicksilver,
outside the repository; delete that folder to forget it.
"""

import base64
import hashlib
import json
import os
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

AUTHORIZE_URL = "https://login.eveonline.com/v2/oauth/authorize"
TOKEN_URL = "https://login.eveonline.com/v2/oauth/token"
ESI_URL = "https://esi.evetech.net/latest"
CALLBACK_URL = "http://localhost:8765/callback"
LOGIN_FILE = Path.home() / ".config" / "quicksilver" / "login.json"
LOGIN_TIMEOUT = 300  # seconds
SCOPES = [
    "esi-characters.read_standings.v1",
    "esi-markets.read_character_orders.v1",
    "esi-skills.read_skills.v1",
    "esi-wallet.read_character_wallet.v1",
]

SKILL_IDS = {
    "Accounting": 16622,
    "Broker Relations": 3446,
    "Advanced Broker Relations": 16597,
    "Trade": 3443,
    "Retail": 3444,
    "Wholesale": 16596,
    "Tycoon": 18580,
}
# Owners of Jita 4-4: their standings lower the broker fee.
CALDARI_NAVY = 1000035
CALDARI_STATE = 500001


def request_json(url, form=None, token=None):
    headers = {"User-Agent": "market-research-script"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = urllib.parse.urlencode(form).encode() if form else None
    request = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def save_login(client_id, refresh_token):
    """Store the login so that only the current user can read it."""
    LOGIN_FILE.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = LOGIN_FILE.with_suffix(".tmp")
    temporary.unlink(missing_ok=True)
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as file:
        json.dump({"client_id": client_id, "refresh_token": refresh_token}, file)
    temporary.replace(LOGIN_FILE)


def wait_for_code(state):
    """Listen on localhost until EVE redirects the browser back with a code."""
    answer = {}

    class Callback(BaseHTTPRequestHandler):
        timeout = 10

        def do_GET(self):
            url = urllib.parse.urlparse(self.path)
            query = dict(urllib.parse.parse_qsl(url.query))
            valid = url.path == "/callback" and secrets.compare_digest(
                query.get("state", "").encode(), state.encode()
            )
            if valid:
                answer.update(query)
            self.send_response(200 if valid else 404)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(b"Done, you can close this tab." if valid else b"")

        def log_message(self, *args):
            """Keep the login code out of the terminal."""

    deadline = time.monotonic() + LOGIN_TIMEOUT
    with HTTPServer(("localhost", 8765), Callback) as server:
        server.timeout = 1
        while not answer and time.monotonic() < deadline:
            server.handle_request()
    if "code" not in answer:
        sys.exit(f"Login failed: {answer.get('error', 'no answer from the browser')}")
    return answer["code"]


def log_in():
    """Log in through the browser with PKCE, which needs no client secret."""
    import os

    from dotenv import load_dotenv

    load_dotenv()
    client_id: str | None = os.getenv("CLIENT_ID", None)
    if not client_id:
        sys.exit("A Client ID is needed.")
    verifier = secrets.token_urlsafe(32)
    digest = hashlib.sha256(verifier.encode()).digest()
    state = secrets.token_urlsafe(16)
    url = f"{AUTHORIZE_URL}?" + urllib.parse.urlencode(
        {
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": CALLBACK_URL,
            "scope": " ".join(SCOPES),
            "state": state,
            "code_challenge": base64.urlsafe_b64encode(digest).rstrip(b"=").decode(),
            "code_challenge_method": "S256",
        }
    )
    print(f"Opening the browser. If it does not open, visit:\n{url}\n")
    webbrowser.open(url)
    return client_id, {
        "grant_type": "authorization_code",
        "code": wait_for_code(state),
        "client_id": client_id,
        "code_verifier": verifier,
    }


def get_access_token():
    if LOGIN_FILE.exists():
        login = json.loads(LOGIN_FILE.read_text())
        client_id = login["client_id"]
        form = {
            "grant_type": "refresh_token",
            "refresh_token": login["refresh_token"],
            "client_id": client_id,
        }
    else:
        client_id, form = log_in()
    try:
        tokens = request_json(TOKEN_URL, form=form)
    except urllib.error.HTTPError as error:
        sys.exit(
            f"EVE rejected the login ({error.code}). Check the Client ID and callback "
            f"URL, delete {LOGIN_FILE} if it exists, and try again."
        )
    save_login(client_id, tokens["refresh_token"])
    return tokens["access_token"]


def read_identity(token):
    """Character id and name, from the token EVE has just sent us over HTTPS."""
    payload = token.split(".")[1]
    padding = "=" * (-len(payload) % 4)
    claims = json.loads(base64.urlsafe_b64decode(payload + padding))
    return int(claims["sub"].split(":")[-1]), claims["name"]


def market_fees(levels, faction_standing, corporation_standing):
    """Sales tax and broker fee at Jita 4-4, as fractions."""
    sales_tax = 0.075 * (1 - 0.11 * levels["Accounting"])
    broker_fee = (
        0.03
        - 0.003 * levels["Broker Relations"]
        - 0.0003 * faction_standing
        - 0.0002 * corporation_standing
    )
    return sales_tax, max(broker_fee, 0.01)


def order_slots(levels):
    return (
        5
        + 4 * levels["Trade"]
        + 8 * levels["Retail"]
        + 16 * levels["Wholesale"]
        + 32 * levels["Tycoon"]
    )


def main():
    folder = Path(sys.argv[1] if len(sys.argv) > 1 else "data")
    folder.mkdir(parents=True, exist_ok=True)
    token = get_access_token()
    character_id, name = read_identity(token)
    base = f"{ESI_URL}/characters/{character_id}"
    # Active levels, not trained ones: an Alpha clone cannot use all it has trained.
    active = {
        skill["skill_id"]: skill["active_skill_level"]
        for skill in request_json(f"{base}/skills/", token=token)["skills"]
    }
    levels = {skill: active.get(i, 0) for skill, i in SKILL_IDS.items()}
    standings = {
        row["from_id"]: row["standing"]
        for row in request_json(f"{base}/standings/", token=token)
    }
    faction = standings.get(CALDARI_STATE, 0)
    corporation = standings.get(CALDARI_NAVY, 0)
    sales_tax, broker_fee = market_fees(levels, faction, corporation)
    result = {
        "name": name,
        "skills": levels,
        "caldari_state_standing": faction,
        "caldari_navy_standing": corporation,
        "sales_tax": sales_tax,
        "broker_fee": broker_fee,
        "order_slots": order_slots(levels),
    }
    path = folder / "character.json"
    path.write_text(json.dumps(result, indent=2) + "\n")

    print(name.upper())
    for skill, level in levels.items():
        print(f"   {skill:<27}{level}")
    print(f"   {'Caldari State standing':<27}{faction:.2f}")
    print(f"   {'Caldari Navy standing':<27}{corporation:.2f}")
    print("\nMARKET FEES AT JITA 4-4")
    print(f"   {'Sales tax':<27}{sales_tax:.2%}")
    print(f"   {'Broker fee':<27}{broker_fee:.2%}")
    print(f"   {'Maximum open orders':<27}{result['order_slots']}")
    print(f"\nSaved to {path}. analyze.py will use these fees.")


if __name__ == "__main__":
    main()
