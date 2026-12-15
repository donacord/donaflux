import base64
import hashlib
import json
import logging
import socket
import struct
import time

from donacord import peripherals

from fluxer_discord import INSTANCES, get_hosts

ALTCHA_HASHES = {
    "PBKDF2/SHA-256": "sha256",
    "PBKDF2/SHA-384": "sha384",
    "PBKDF2/SHA-512": "sha512",
}
CAPTCHA_CODES = ("CAPTCHA_REQUIRED", "INVALID_CAPTCHA")
CAPTCHA_ATTEMPTS = 3
SOLVE_TIMEOUT = 60
logger = logging.getLogger(__name__)


def log_api_error(status, data, function_name):
    """Add api response error to log"""
    text = f"{function_name}: Response code {status}"
    if data.get("code"):
        text += f"; Error code: {data["code"]}"
    if data.get("message"):
        text += f" - {data["message"]}"
    logger.warning(text)


def solve_altcha(challenge):
    """Solve ALTCHAv2 proof-of-work challenge, return value for X-Captcha-Token header"""
    params = challenge.get("parameters") or {}
    hash_name = ALTCHA_HASHES.get(params.get("algorithm"))
    if not hash_name or "signature" not in challenge:
        logger.warning(f"Unsupported captcha challenge: {params.get("algorithm")}")
        return None
    try:
        nonce = bytes.fromhex(params["nonce"])
        salt = bytes.fromhex(params["salt"])
        cost = int(params["cost"])
        key_length = int(params.get("keyLength", 32))
        prefix = params["keyPrefix"].lower()
    except (KeyError, ValueError):
        logger.warning("Malformed captcha challenge")
        return None
    start = time.monotonic()
    for counter in range(2**32):
        key = hashlib.pbkdf2_hmac(hash_name, nonce + struct.pack(">I", counter), salt, cost, key_length)
        if key.hex().startswith(prefix):
            solution = {"counter": counter, "derivedKey": key.hex(), "time": int((time.monotonic() - start) * 1000)}
            token = {"challenge": {"parameters": params, "signature": challenge["signature"]}, "solution": solution}
            return base64.b64encode(json.dumps(token, separators=(",", ":")).encode("utf-8")).decode("utf-8")
        if counter % 256 == 0 and time.monotonic() - start > SOLVE_TIMEOUT:
            break
    logger.warning("Captcha was not solved in time")
    return None


class Discord():
    """Methods for authenticating on Fluxer using REST API"""

    def __init__(self, host, client_prop, user_agent, proxy=None):
        hosts = get_hosts(host, proxy=proxy, user_agent=user_agent)
        if not hosts:
            raise SystemExit(f"Could not get endpoints for host: {host}")
        api = hosts[0]
        self.hostname, self.port, self.tls = api
        self.prefix = INSTANCES.get(api, {}).get("api_prefix", "")
        self.host = self.hostname if self.port in (80, 443) else f"{self.hostname}:{self.port}"   # used for links and header
        logger.debug(f"Endpoints: API={self.hostname}:{self.port}{self.prefix}")
        self.header = {
            "Accept": "*/*",
            "Content-Type": "application/json",
            "User-Agent": user_agent,
        }
        if client_prop:
            self.header["X-Fluxer-Client-Properties"] = client_prop
        self.user_agent = user_agent
        self.proxy = proxy


    def request(self, method, path, body=None, headers=None):
        """Perform request on new connection"""
        header = self.header.copy()
        header.update(headers or {})
        connection = None
        try:
            connection = peripherals.get_connection(self.hostname, self.port, timeout=2, proxy=self.proxy, tls=self.tls)
            connection.request(method, self.prefix + path, body, header)
            response = connection.getresponse()
            status = response.status
            raw = response.read()
        except (socket.gaierror, TimeoutError, OSError):
            return None, None
        finally:
            if connection:
                connection.close()
        try:
            data = json.loads(raw) if raw else {}
        except ValueError:
            data = {}
        return status, data if isinstance(data, dict) else {}


    def login(self, email, password):
        """
        Login this user using email and password, solving altcha if host requests.
        Codes:
        0 - success
        1 - mfa required
        2 - wrong email/password
        4 - verify email (new IP address, use authorize_ip with token from email, then login again)
        5 - account suspended
        7 - captcha required
        8 - network error
        """
        message_data = json.dumps({"login": str(email), "password": str(password)})
        headers = {}
        for _ in range(CAPTCHA_ATTEMPTS):
            status, data = self.request("POST", "/v1/auth/login", message_data, headers)
            if status is None:
                return 8, None
            if status == 200:
                if data.get("token"):
                    return 0, data["token"]
                if data.get("mfa"):
                    mfa_options = []
                    if data.get("totp") or data.get("backup_codes"):
                        mfa_options.append("TOTP")
                    return 1, {
                        "mfa_options": mfa_options,
                        "ticket": data["ticket"],
                        "login_instance_id": None,   # missing in fluxer
                        "webauthn": data.get("webauthn", False),
                    }
                return 8, None
            if data.get("code") in CAPTCHA_CODES:
                token = solve_altcha(data.get("altcha_challenge") or {})
                if not token:
                    return 7, None
                headers = {"X-Captcha-Token": token}
                continue
            break
        log_api_error(status, data, "login")
        code = data.get("code")
        if code in ("INVALID_EMAIL_OR_PASSWORD", "INVALID_LOGIN_OR_PASSWORD"):
            return 2, None
        if code == "IP_AUTHORIZATION_REQUIRED":
            return 4, None
        if code in ("ACCOUNT_SUSPENDED_TEMPORARILY", "ACCOUNT_SUSPENDED_PERMANENTLY"):
            return 5, None
        if code in CAPTCHA_CODES:
            return 7, None
        return 8, None


    def phone_verify(self, phone, code):   # noqa
        """Verify phone number and receive ip authorization token, missing in fluxer"""
        return 1, None


    def send_mfa_sms(self, mfa_ticket):   # noqa
        """Send mfa code over sms, missing in fluxer"""
        return 1, None


    def authorize_ip(self, auth_token):
        """Authorize this ip with token received over email"""
        status, data = self.request("POST", "/v1/auth/authorize-ip", json.dumps({"token": auth_token}))
        if status is None:
            return 2
        if status == 204:
            return 0
        log_api_error(status, data, "authorize_ip")
        return 1


    def verify_mfa(self, auth_type, code, login_instance_id, ticket):   # noqa
        """Verify multi-factor authentication and get token, only totp works in fluxer"""
        if auth_type != "totp":
            logger.warning(f"MFA type {auth_type} is not supported by fluxer")
            return 1, None
        status, data = self.request("POST", "/v1/auth/login/mfa/totp", json.dumps({"code": code, "ticket": ticket}))
        if status is None:
            return 2, None
        if status == 200 and data.get("token"):
            return 0, data["token"]
        log_api_error(status, data, "verify_mfa")
        return 1, None


    def exchange_ticket(self, ticket):   # noqa
        """Exchange remote authentication ticket, missing in fluxer"""
        return 1, None


class Gateway():
    """Remote authentication (qr code login) does not exist in fluxer yet"""
    def __init__(self, user_agent, host=None, proxy=None):   # noqa
        self.enabled = False
    def connect(self): return False   # noqa
    def disconnect_ws(self, timeout=2, status=1000): pass   # noqa
    def get_state(self): return 4   # noqa
    def get_fingerprint(self): return None   # noqa
    def get_user(self): return "", ""   # noqa
    def get_ticket(self): return None   # noqa
    def get_remaining_time(self): return 0   # noqa
