import http.client
import logging
import mimetypes
import os
import socket
import threading
import time
import urllib.parse
import uuid
from functools import lru_cache

try:
    import orjson as json
except ImportError:
    try:
        import ujson as json
    except ImportError:
        import json

from donacord import peripherals, utils

from fluxer_message import (
    prepare_message,
    prepare_messages,
    set_media_host,
)

FLUXER_HOST = "fluxer.app"
FLUXER_DEFAULT_ENDPOINTS = {
    "api_public": "https://api.fluxer.app",
    "gateway": "wss://gateway.fluxer.app",
    "media": "https://fluxerusercontent.com",
    "static_cdn": "https://fluxerstatic.com",
    "webapp": "https://web.fluxer.app",
    "invite": "https://web.fluxer.app/invite",
}
WELL_KNOWN_FLUXER = "/.well-known/fluxer"
DISCORD_EPOCH = 1420070400
MAX_CONNECTION_POOL = 10
MAX_CONNECTION_AGE = 55 * 30
CONNECTION_TIMEOUT = 2
RETRY_DELAY = 0.3
SEARCH_PARAMS = ("content", "channel_id", "author_id", "mentions", "has", "max_id", "min_id", "pinned", "offset")
SEARCH_HAS_OPTS = ("link", "embed", "poll", "file", "video", "image", "sound", "sticker", "forward")
PING_OPTIONS = ["all", "mentions", "nothing", "default"]   # must be list
SUPPRESS_OPTIONS = ("suppress_everyone", "suppress_roles")
UPLOAD_PART_MIN = 10485760
USER_GUILD_SETTINGS = {}   # shared with fluxer_gateway
INSTANCES = {}   # filled by get_hosts(), keyed by api tuple
logger = logging.getLogger(__name__)


def log_api_error(data, status, function_name):
    """Add api response error to log"""
    text = f"{function_name}: Response code {status}"
    error_code = error_message = None
    if data:
        try:
            body = json.loads(data)
            error_message = body.get("message")
            error_code = body.get("code")
            paths = [f"{x.get("path")}: {x.get("message")}" for x in body.get("errors", [])]
            if paths:
                error_message = f"{error_message} ({"; ".join(paths)})"
        except Exception:
            error_message = data.decode("utf-8").strip()
    if error_code:
        text += f"; Error code: {error_code}"
    if error_message:
        text += f" - {error_message}"
    logger.warning(text)


def generate_nonce():
    """Generate nonce string - current UTC time as snowflake"""
    return str((int(time.time() * 1000) - DISCORD_EPOCH * 1000) << 22)


def build_multipart_body(data, files=None):
    """
    Build multipart/form-data body for http.client.
    Files is list of (index, filename, content_type, bytes), sent as files[index].
    """
    boundary = "------fluxerformboundary" + uuid.uuid4().hex
    body = bytearray()
    body += ("--" + boundary + "\r\n").encode("utf-8")
    body += b'Content-Disposition: form-data; name="payload_json"\r\n'
    body += b"Content-Type: application/json\r\n\r\n"
    body += json.dumps(data).encode("utf-8") + b"\r\n"
    for index, filename, content_type, content in files or []:
        safe_name = filename.replace('"', "_")
        body += ("--" + boundary + "\r\n").encode("utf-8")
        body += f'Content-Disposition: form-data; name="files[{index}]"; filename="{safe_name}"\r\n'.encode("utf-8")
        body += f"Content-Type: {content_type}\r\n\r\n".encode("utf-8")
        body += content + b"\r\n"
    body += ("--" + boundary + "--\r\n").encode("utf-8")
    return bytes(body), f"multipart/form-data; boundary={boundary}", str(len(body))


def safe_read(response):
    """Safely read response"""
    try:
        return response.read()
    except Exception:
        return None


def split_url(url):
    """Split url or host into (hostname, port, tls), scheme is optional and defaults to tls"""
    parsed_url = urllib.parse.urlsplit(url if "//" in url else "//" + url)
    tls = parsed_url.scheme not in ("http", "ws")
    return parsed_url.hostname, parsed_url.port or (443 if tls else 80), tls


def get_prefix(url):
    """Get path prefix of url, without trailing slash"""
    return urllib.parse.urlsplit(url).path.rstrip("/")

@lru_cache(maxsize=1)
def get_hosts(host=None, proxy=None, user_agent="donacord"):
    """Get api, cdn, dyn_cdn and gateway endpoints"""
    base_host, base_port, base_tls = split_url(host or FLUXER_HOST)
    base = base_host if base_port == (443 if base_tls else 80) else f"{base_host}:{base_port}"
    instance = None
    connection = None
    try:
        connection = peripherals.get_connection(base_host, base_port, timeout=5, proxy=proxy, tls=base_tls)
        connection.request("GET", WELL_KNOWN_FLUXER, None, {"Accept": "application/json", "User-Agent": user_agent})
        response = connection.getresponse()
        data = response.read()
        if response.status == 200:
            instance = json.loads(data)
    except Exception as e:
        logger.warning(f"Instance discovery failed for {host}: {e}")
    if connection:
        connection.close()

    if instance:
        features = instance.get("features", {})
        endpoints = instance["endpoints"]
    else:
        logger.warning("Instance discovery failed, using guessed endpoints")
        features = {}
        if base_host.endswith(FLUXER_HOST):
            endpoints = FLUXER_DEFAULT_ENDPOINTS
        else:
            http_scheme = "https" if base_tls else "http"
            endpoints = {
                "api_public": f"{http_scheme}://{base}/api",
                "gateway": f"{"wss" if base_tls else "ws"}://{base}/gateway",
                "media": f"{http_scheme}://{base}/media",
                "static_cdn": f"{http_scheme}://{base}/static",
                "webapp": f"{http_scheme}://{base}",
                "invite": f"{http_scheme}://{base}/invite",
            }

    api_url = endpoints.get("api_public") or endpoints.get("api")
    if not api_url:
        logger.warning("Instance has no api endpoint")
        return None
    cdn_url = endpoints.get("media") or api_url
    api = split_url(api_url)
    cdn = split_url(cdn_url)
    gateway_url = endpoints.get("gateway")
    gateway = (*split_url(gateway_url), get_prefix(gateway_url)) if gateway_url else None   # (hostname, port, tls, path prefix)
    static_url = endpoints.get("static_cdn") or cdn_url
    static_host, static_port, _ = split_url(static_url)
    INSTANCES[api] = {
        "api_prefix": get_prefix(api_url),
        "cdn_prefix": get_prefix(cdn_url),
        "static": (static_host, static_port, get_prefix(static_url)),
        "presigned": bool(features.get("presigned_attachment_uploads")),
        "proxy_attachments": bool(features.get("proxy_attachments_through_api")),
        "invite_base": (endpoints.get("invite") or "").rstrip("/"),
        "web_host": urllib.parse.urlsplit(endpoints.get("webapp") or api_url).netloc,   # for links to web app and header
    }
    logger.debug(f"Endpoints: API={api}, CDN={cdn}, gateway={gateway}")
    return api, cdn, cdn, gateway, None


def settings_to_proto(settings):
    """Translate fluxer user settings to donacord settings proto dict"""
    proto = {
        "text_and_images": {
            "gif_auto_play": settings.get("gif_auto_play"),
            "render_embeds": settings.get("render_embeds"),
        },
    }
    status = {"status": settings.get("status"), "show_current_game": True}
    custom = settings.get("custom_status")
    if custom:
        status["custom_status"] = {
            "text": custom.get("text"),
            "emoji_id": custom.get("emoji_id"),
            "emoji_name": custom.get("emoji_name"),
            "animated": custom.get("emoji_animated", False),
        }
    proto["status"] = status
    folders = []
    positions = []
    for folder in settings.get("guild_folders") or []:
        guild_ids = folder.get("guild_ids", [])
        positions += guild_ids
        if folder.get("id") == -1:
            folders += [{"id": None, "name": None, "guild_ids": [x]} for x in guild_ids]
        else:
            folders.append({
                "id": folder.get("id"),
                "name": folder.get("name"),
                "color": folder.get("color"),
                "guild_ids": guild_ids,
            })
    proto["guild_folders"] = {"folders": folders, "guild_positions": positions}
    return proto


def clean_overrides(overrides):
    """Convert channel notification overrides from output form to input form"""
    cleaned = {}
    for channel_id, override in (overrides or {}).items():
        item = {
            "collapsed": override.get("collapsed", False),
            "message_notifications": override.get("message_notifications", 3),
            "muted": override.get("muted", False),
            "mute_config": override.get("mute_config"),
            "unread_badges": override.get("unread_badges"),
        }
        if override.get("flags"):
            item["flags"] = override["flags"]
        cleaned[str(channel_id)] = item
    return cleaned


class Discord():
    """Methods for fetching and sending data to Fluxer using REST API"""

    def __init__(self, token, api, cdn, dyn_cdn, client_prop, user_agent, proxy=None):   # noqa
        # api, cdn and dyn_cdn are (hostname, port, tls) tuples from get_hosts()
        self.token = token
        self.header = {
            "Accept": "*/*",
            "Authorization": self.token,
            "Content-Type": "application/json",
            "User-Agent": user_agent,
            "X-Fluxer-Features": "channel_threads",
        }
        self.bot = self.token.startswith("Bot")
        self.user_agent = user_agent
        self.proxy = proxy
        self.api_host, self.api_port, self.tls = api
        self.cdn_host, self.cdn_port, _ = cdn
        self.dyn_cdn_host, self.dyn_cdn_port, _ = dyn_cdn
        info = INSTANCES.get(api, {})   # filled by get_hosts()
        self.api_prefix = info.get("api_prefix", "")
        self.cdn_prefix = info.get("cdn_prefix", "")
        self.static_host, self.static_port, self.static_prefix = info.get("static", (self.cdn_host, self.cdn_port, self.cdn_prefix))
        self.presigned = info.get("presigned", False)
        self.proxy_attachments = info.get("proxy_attachments", False)
        self.invite_base = info.get("invite_base", "")
        self.host = info.get("web_host", self.api_host)   # for links to web app and header
        cdn_netloc = self.cdn_host if self.cdn_port == (443 if self.tls else 80) else f"{self.cdn_host}:{self.cdn_port}"
        set_media_host(cdn_netloc + self.cdn_prefix)   # for attachment urls in message content
        logger.debug(f"Endpoints: API={self.api_host}{self.api_prefix}, CDN={self.cdn_host}")

        self.connection = None
        self.connection_time = 0
        self.connection_pool = []
        self.connection_pool_lock = threading.Lock()
        self.cdn_connection = None
        self.cdn_connection_lock = threading.Lock()
        self.cdn_connection_last_use = time.monotonic()
        self.total_requests = 0

        self.my_id = self.get_my_id(exit_on_error=True)
        self.activity_token = None
        self.protos = [[], []]
        self.fluxer_settings = {}
        self.stickers = []
        self.my_commands = []
        self.my_apps = []
        self.guild_commands = []
        self.threads = []
        self.uploading = []
        self.pending_uploads = {}
        self.voice_regions = []
        self.ranked_voice_regions = []
        self.attachment_id = 1


    def get_sticker_url(self, sticker):
        """Generate sticker download url from its type and id"""
        if sticker.get("animated") or sticker.get("format_type") in (2, 4):
            return f"https://{self.cdn_host}{self.cdn_prefix}/stickers/{sticker["id"]}.gif"
        return f"https://{self.cdn_host}{self.cdn_prefix}/stickers/{sticker["id"]}.webp"


    def check_expired_attachment_url(self, url):
        """Check if provided url is attachment and return its queries"""
        parsed_url = urllib.parse.urlsplit(url)
        if self.cdn_host in parsed_url.netloc or (self.proxy_attachments and self.api_host in parsed_url.netloc):
            return dict(urllib.parse.parse_qsl(parsed_url.query))
        return None


    def get_file_id(self, url):
        """Get file id from attachment url"""
        parsed_url = urllib.parse.urlsplit(url)
        if self.cdn_host not in parsed_url.netloc and self.api_host not in parsed_url.netloc:
            return None
        parts = parsed_url.path.strip("/").split("/")
        if "attachments" not in parts:
            return None
        index = parts.index("attachments")
        offset = 1 if "channels" in parts[:index] else 2
        if len(parts) > index + offset:
            return parts[index + offset]
        return None


    def get_connection(self, host, port, timeout=CONNECTION_TIMEOUT, tls=None):
        """Get connection object and handle proxying, tls defaults to api tls"""
        return peripherals.get_connection(host, port, timeout=timeout, proxy=self.proxy, tls=self.tls if tls is None else tls)


    def request(self, method, path, body=None, headers=None, timeout=CONNECTION_TIMEOUT, exit_on_error=False):
        """Perform fluxer api request; try to use existing keepalive connection, or create new one; handle threading by using connection pool; and recreate connections if server timeout them after 55 minutes"""
        self.total_requests += 1
        path = self.api_prefix + path
        entry = None
        connection = None
        now = int(time.monotonic())

        # get first free connection or create new one
        with self.connection_pool_lock:
            for e in self.connection_pool:
                if not e[1]:
                    entry = e
                    connection = e[0]
                    if now - e[2] > MAX_CONNECTION_AGE or connection.sock is None:
                        try:
                            connection.close()
                        except Exception:
                            pass
                        connection = self.get_connection(self.api_host, self.api_port, timeout)
                        e[0] = connection
                    break
            if entry is None:
                if len(self.connection_pool) < MAX_CONNECTION_POOL:
                    connection = self.get_connection(self.api_host, self.api_port, timeout)
                    entry = [connection, True, now]
                    self.connection_pool.append(entry)
                else:   # all connections busy
                    logger.error("Could not perform request: connection pool is full!")
                    return None, None
            entry[1] = True

        # do request
        try:
            try:
                connection.request(method, path, body, headers)
                response = connection.getresponse()
                data = response.read()
            except (BrokenPipeError, ConnectionResetError, http.client.RemoteDisconnected, TimeoutError):
                # server closed keepalive
                try:
                    connection.close()
                except Exception:
                    pass
                connection = self.get_connection(self.api_host, self.api_port, timeout)
                entry[0] = connection
                connection.request(method, path, body, headers)
                response = connection.getresponse()
                data = response.read()
            return data, response.status

        # network errors
        except Exception as e:
            # connection is probably unusable so remove it
            try:
                connection.close()
            except Exception:
                pass
            with self.connection_pool_lock:
                self.connection_pool.remove(entry)
            logger.error(f"Network error: {e}")
            if exit_on_error:
                raise SystemExit(f"Network error: {e}")
            return None, None
        finally:
            if entry:
                entry[1] = False
                entry[2] = now


    def get_my_id(self, exit_on_error=False):
        """Get my fluxer user ID"""
        url = "/v1/users/@me"
        data, status = self.request("GET", url, None, self.header, exit_on_error=exit_on_error)
        if not status:
            return None
        if status == 200:
            return json.loads(data)["id"]
        if status in (400, 401):   # bad request or unauthorized
            logger.error("Unauthorized access. Probably invalid token. Exiting...")
            raise SystemExit("Unauthorized access. Probably invalid token. Exiting..." + "\nLaunch donacord with -a or --manager to change it.")
        log_api_error(data, status, "get_my_id")
        raise SystemExit("Network error: See log for more info")


    def get_user(self, user_id, extra=False):
        """Get relevant information about specified user"""
        # needs relationship or shared guild, falls back to public user (bio and pronouns are None)
        # missing in fluxer: tag, avatar_decoration_data
        url = f"/v1/users/{user_id}/profile"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 403:
            data, status = self.request("GET", f"/v1/users/{user_id}", None, self.header)
        if status == 200:
            data = json.loads(data)
            user = data["user"]
            profile = data.get("user_profile") or {}
            if extra:   # extra data for rpc
                extra_data = {
                    "avatar": user.get("avatar"),
                    "avatar_decoration_data": None,
                    "discriminator": user.get("discriminator"),
                    "flags": user.get("flags"),
                    "premium_type": data.get("premium_type"),
                }
            else:
                extra_data = None
            return {
                "id": user["id"],
                "guild_id": None,
                "username": user["username"],
                "global_name": user.get("global_name"),
                "nick": None,
                "bio": profile.get("bio"),
                "pronouns": profile.get("pronouns"),
                "joined_at": None,
                "tag": None,
                "bot": user.get("bot"),
                "extra": extra_data,
                "roles": None,
            }
        log_api_error(data, status, "get_user")
        return False


    def get_user_guild(self, user_id, guild_id):
        """Get relevant information about specified user in a guild"""
        # missing in fluxer: tag
        url = f"/v1/users/{user_id}/profile?guild_id={guild_id}"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 200:
            data = json.loads(data)
            user = data["user"]
            profile = data.get("user_profile") or {}
            member = data.get("guild_member")
            if member:
                nick = member.get("nick")
                roles = member.get("roles")
                joined_at = (member.get("joined_at") or "")[:10] or None
            else:   # not in the same guild
                nick = None
                roles = None
                joined_at = None
            bio = profile.get("bio")
            pronouns = profile.get("pronouns")
            guild_profile = data.get("guild_member_profile") or {}
            if guild_profile.get("pronouns"):
                pronouns = guild_profile["pronouns"]
            if guild_profile.get("bio"):
                bio = guild_profile["bio"]
            return {
                "id": user["id"],
                "guild_id": guild_id,
                "username": user["username"],
                "global_name": user.get("global_name"),
                "nick": nick,
                "bio": bio,
                "pronouns": pronouns,
                "joined_at": joined_at,
                "tag": None,
                "bot": user.get("bot"),
                "roles": roles,
            }
        log_api_error(data, status, "get_user_guild")
        return False


    def get_dms(self):
        """
        Get list of open DMs with their recipient
        Same as gateway.get_dms()
        DM types:
        1 - single person text
        3 - group DM (name is not None)
        """
        url = "/v1/users/@me/channels"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 200:
            data = json.loads(data)
            dms = []
            dms_id = []
            for dm in data:
                recipients = []
                for recipient in dm.get("recipients", []):
                    recipients.append({
                        "id": recipient["id"],
                        "username": recipient["username"],
                        "global_name": recipient.get("global_name"),
                    })
                name = dm.get("name")
                if not name and dm["type"] == 1 and recipients:
                    name = recipients[0].get("global_name")
                dms.append({
                    "id": dm["id"],
                    "type": dm["type"],
                    "recipients": recipients,
                    "name": name,
                })
                dms_id.append(dm["id"])
            return dms, dms_id
        log_api_error(data, status, "get_dms")
        return [], []


    def get_channels(self, guild_id):
        """
        Get channels belonging to specified guild
        Channel types:
        0 - text
        2 - voice
        4 - category
        5 - announcement
        11/12 - thread
        15 - forum (contains only threads)
        998 - link channel (fluxer only, url is in topic)
        """
        url = f"/v1/guilds/{guild_id}/channels"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 200:
            data = json.loads(data)
            channels = []
            for channel in data:
                topic = channel.get("topic")
                if channel["type"] == 998 and not topic:
                    topic = channel.get("url")
                channels.append({
                    "id": channel["id"],
                    "type": channel["type"],
                    "name": channel.get("name", "Unknown"),
                    "topic": topic,
                    "parent_id": channel.get("parent_id"),
                    "position": channel.get("position", 0),
                })
            return channels
        log_api_error(data, status, "get_channels")
        return []


    def get_messages(self, channel_id, num=50, before=None, after=None, around=None, avatars=False):
        """Get specified number of messages, optionally number before and after message ID"""
        url = f"/v1/channels/{channel_id}/messages?limit={min(num, 100)}"
        if before:
            url += f"&before={before}"
        if after:
            url += f"&after={after}"
        if around:
            url += f"&around={around}"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 200:
            data = json.loads(data)
            # debug_chat
            # from donacord import debug
            # debug.save_json(data, "messages.json", False)
            return prepare_messages(data, avatars=avatars)
        log_api_error(data, status, "get_messages")
        return []


    def get_message_raw(self, channel_id, message_id):
        """Get one raw message, used to build message attachment update"""
        url = f"/v1/channels/{channel_id}/messages/{message_id}"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 200:
            return json.loads(data)
        log_api_error(data, status, "get_message_raw")
        return []


    def get_reactions(self, channel_id, message_id, reaction):
        """Get reaction users for specified message"""
        encoded_reaction = urllib.parse.quote(reaction)
        url = f"/v1/channels/{channel_id}/messages/{message_id}/reactions/{encoded_reaction}?limit=50"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 200:
            users = []
            for user in json.loads(data):
                users.append({
                    "id": user["id"],
                    "username": user["username"],
                    "global_name": user.get("global_name"),
                })
            return users
        log_api_error(data, status, "get_reactions")
        return []


    def get_mentions(self, num=25, roles=True, everyone=True):
        """Get specified number of mentions, optionally including role and everyone mentions"""
        url = f"/v1/users/@me/mentions?limit={min(num, 100)}"
        if roles:
            url += "&roles=true"
        if everyone:
            url += "&everyone=true"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 200:
            mentions = []
            for mention in json.loads(data):
                mentions.append({
                    "id": mention["id"],
                    "channel_id": mention["channel_id"],
                    "timestamp": mention["timestamp"],
                    "content": mention["content"],
                    "user_id": mention["author"]["id"],
                    "username": mention["author"]["username"],
                    "global_name": mention["author"].get("global_name"),
                })
            return mentions
        log_api_error(data, status, "get_mentions")
        return []


    def get_stickers(self):
        """Get default stickers, fluxer has no default stickers"""
        return self.stickers


    def get_settings_proto(self, num):
        """Get general user settings, translated from fluxer settings"""
        if num != 1:
            return {}
        if self.protos[0]:
            return self.protos[0]
        url = "/v1/users/@me/settings"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return {}
        if status == 200:
            self.fluxer_settings = json.loads(data)
            self.protos[0] = settings_to_proto(self.fluxer_settings)
            return self.protos[0]
        log_api_error(data, status, "get_settings_proto")
        return {}


    def patch_settings_proto(self, num, data):
        """Patch general user settings, translated to fluxer settings"""
        # translated to fluxer settings: status, custom_status, guild_folders, gif_auto_play, render_embeds
        if num != 1:
            return True
        if not self.protos[0]:
            self.get_settings_proto(1)
        body = {}
        if "status" in data:
            status_data = data["status"]
            if status_data.get("status"):
                body["status"] = status_data["status"]
            if "custom_status" in status_data:
                custom = status_data["custom_status"] or {}
                custom_body = {}
                if custom.get("text"):
                    custom_body["text"] = custom["text"]
                if custom.get("emoji_id"):
                    custom_body["emoji_id"] = str(custom["emoji_id"])
                elif custom.get("emoji_name"):
                    custom_body["emoji_name"] = custom["emoji_name"]
                body["custom_status"] = custom_body or None
            else:
                body["custom_status"] = None
        if "guild_folders" in data:
            folders = data["guild_folders"].get("folders", [])
            old_folders = self.fluxer_settings.get("guild_folders")
            old = {x.get("id"): x for x in old_folders or []}
            uncategorized = []
            named = []
            for folder in folders:
                guild_ids = folder.get("guild_ids", [])
                if folder.get("id") is None:
                    uncategorized += guild_ids
                    continue
                prev = old.get(folder["id"], {})
                named.append({
                    "id": folder["id"],
                    "name": folder.get("name"),
                    "color": folder.get("color") or prev.get("color") or 0,
                    "flags": prev.get("flags", 0),
                    "icon": prev.get("icon", "folder"),
                    "guild_ids": guild_ids,
                })
            body["guild_folders"] = [{"id": -1, "name": None, "color": 0, "flags": 0, "icon": "folder", "guild_ids": uncategorized}] + named
        images = data.get("text_and_images", {})
        for key in ("gif_auto_play", "render_embeds"):
            if images.get(key) is not None:
                body[key] = images[key]
        if not body:
            return False
        self.protos[0].update(data)
        url = "/v1/users/@me/settings"
        resp, status = self.request("PATCH", url, json.dumps(body), self.header)
        if not status:
            return None
        if status == 200:
            self.fluxer_settings = json.loads(resp)
            return True
        log_api_error(resp, status, "patch_settings_proto")
        return False


    def patch_settings_old(self, setting, value):   # noqa
        """Patch account settings using old API"""
        return self.patch_settings_proto(setting, value)


    def get_rpc_app(self, app_id):   # noqa
        """Get data about Discord RPC application, missing in fluxer"""
        return 2, None   # not found


    def get_rpc_app_assets(self, app_id):   # noqa
        """Get Discord application assets list, missing in fluxer"""
        return []


    def get_rpc_app_external(self, app_id, asset_url):   # noqa
        """Get Discord application external assets, missing in fluxer"""
        return True


    def prepare_attachments(self, attachments, voice=None):
        """Convert donacord ready attachments to fluxer message attachments"""
        ready = []
        files = []
        for attachment in attachments or []:
            plan = self.pending_uploads.get(attachment.get("upload_url"))
            if not plan:
                continue
            index = len(ready)
            entry = {"id": index, "filename": plan["name"]}
            if plan["mode"] == "inline":
                try:
                    with open(plan["path"], "rb") as f:
                        files.append((index, plan["name"], plan["content_type"], f.read()))
                except OSError as e:
                    logger.warning(f"Cant read attachment {plan["path"]}: {e}")
                    continue
                entry["content_type"] = plan["content_type"]
            else:
                entry["upload_filename"] = plan["upload_filename"]
                entry["file_size"] = plan["size"]
                entry["content_type"] = plan["content_type"]
            if voice:
                entry["duration"] = voice[0]
                entry["waveform"] = voice[1]
            ready.append(entry)
        return ready, files


    def send_message(self, channel_id, message_content, reply_id=None, reply_channel_id=None, reply_guild_id=None, reply_ping=True, attachments=None, stickers=None, embeds=None, nonce=None, echo=False):
        """Send a message in the channel with reply with or without ping"""
        if not nonce:
            nonce = generate_nonce()
        message_dict = {
            "content": message_content,
            "nonce": nonce,
        }
        if reply_id and reply_channel_id:
            message_dict["message_reference"] = {
                "message_id": reply_id,
                "channel_id": reply_channel_id,
            }
            if reply_guild_id:
                message_dict["message_reference"]["guild_id"] = reply_guild_id
            if not reply_ping:
                message_dict["allowed_mentions"] = {
                    "parse": ["users", "roles", "everyone"],
                    "replied_user": False,
                }
        if stickers:
            message_dict["sticker_ids"] = stickers
        if embeds and self.bot:
            message_dict["embeds"] = embeds
        ready, files = self.prepare_attachments(attachments)
        if ready:
            message_dict["attachments"] = ready
        url = f"/v1/channels/{channel_id}/messages"
        if files:
            body, content_type, content_len = build_multipart_body(message_dict, files)
            header = self.header.copy()
            header.update({"Content-Type": content_type, "Content-Length": content_len})
            data, status = self.request("POST", url, body, header, timeout=60)
        else:
            data, status = self.request("POST", url, json.dumps(message_dict), self.header)
        if status == 200 and attachments:
            for attachment in attachments:
                self.pending_uploads.pop(attachment.get("upload_url"), None)
        if not status:
            return None
        if status == 200:
            return prepare_message(json.loads(data)) if echo else True
        log_api_error(data, status, "send_message")
        return False


    def update_message(self, channel_id, message_id, message_content, embeds=None, echo=False):
        """Update the message in the channel"""
        message_dict = {"content": message_content}
        if embeds and self.bot:
            message_dict["embeds"] = embeds
        url = f"/v1/channels/{channel_id}/messages/{message_id}"
        data, status = self.request("PATCH", url, json.dumps(message_dict), self.header)
        if not status:
            return None
        if status == 200:
            return prepare_message(json.loads(data)) if echo else True
        log_api_error(data, status, "update_message")
        return False


    def update_message_key(self, channel_id, message_id, key, value):
        """Update only one message key, attachments are converted to references to existing attachments"""
        if key == "attachments":
            refs = []
            for attachment in value:
                ref = {"id": attachment["id"]}
                for field in ("title", "description"):
                    if attachment.get(field):
                        ref[field] = attachment[field]
                refs.append(ref)
            value = refs
        message_data = json.dumps({key: value})
        url = f"/v1/channels/{channel_id}/messages/{message_id}"
        data, status = self.request("PATCH", url, message_data, self.header)
        if not status:
            return None
        if status == 200:
            return True
        log_api_error(data, status, "update_message_key")
        return False


    def delete_message(self, channel_id, message_id):
        """Delete the message from the channel"""
        url = f"/v1/channels/{channel_id}/messages/{message_id}"
        data, status = self.request("DELETE", url, None, self.header)
        if not status:
            return None
        if status == 204:
            return True
        log_api_error(data, status, "delete_message")
        return False


    def ack(self, channel_id, message_id, manual=False):
        """Send information that this channel has been seen up to this message"""
        if self.bot:
            return True
        message_data = json.dumps({"manual": True}) if manual else json.dumps({})
        url = f"/v1/channels/{channel_id}/messages/{message_id}/ack"
        data, status = self.request("POST", url, message_data, self.header)
        if not status:
            return None
        if status in (200, 204):
            return True
        log_api_error(data, status, "ack")
        return False


    def ack_bulk(self, channels):
        """
        Send information that this channel has been seen up to this message
        channels is a list of dicts: [{channel_id, message_id}, ...]
        """
        states = [{"channel_id": x["channel_id"], "message_id": x["message_id"]} for x in channels]
        url = "/v1/read-states/ack-bulk"
        for start in range(0, len(states), 100):   # must split in chunks of 100
            message_data = json.dumps({"read_states": states[start:start+100]})
            data, status = self.request("POST", url, message_data, self.header)
            if not status:
                return None
            if status != 204:
                log_api_error(data, status, "ack_bulk")
                return False
        return True


    def send_typing(self, channel_id):
        """Set '[username] is typing...' status on specified channel and return slowmode seconds"""
        url = f"/v1/channels/{channel_id}/typing"
        data, status = self.request("POST", url, None, self.header)
        if not status:
            return None
        if status == 204:
            return True
        if status == 200:
            try:
                return int(json.loads(data)["message_send_cooldown_ms"] / 1000)
            except Exception:
                return True
        log_api_error(data, status, "send_typing")
        return False


    def send_reaction(self, channel_id, message_id, reaction):
        """Send reaction to specified message"""
        encoded_reaction = urllib.parse.quote(reaction)
        url = f"/v1/channels/{channel_id}/messages/{message_id}/reactions/{encoded_reaction}/@me"
        data, status = self.request("PUT", url, None, self.header)
        if not status:
            return None
        if status == 204:
            return True
        log_api_error(data, status, "send_reaction")
        return False


    def remove_reaction(self, channel_id, message_id, reaction):
        """Remove reaction from specified message"""
        encoded_reaction = urllib.parse.quote(reaction)
        url = f"/v1/channels/{channel_id}/messages/{message_id}/reactions/{encoded_reaction}/@me"
        data, status = self.request("DELETE", url, None, self.header)
        if not status:
            return None
        if status == 204:
            return True
        log_api_error(data, status, "remove_reaction")
        return False


    def patch_guild_settings(self, guild_id, body):
        """Patch user guild settings, return new settings object"""
        key = str(guild_id) if guild_id else "@me"
        url = f"/v1/users/@me/guilds/{key}/settings"
        data, status = self.request("PATCH", url, json.dumps(body), self.header)
        if status == 200:
            settings = json.loads(data)
            USER_GUILD_SETTINGS[key] = settings
            return settings
        if status:
            log_api_error(data, status, "patch_guild_settings")
        return None


    def set_override(self, guild_id, channel_id, changes):
        """Change one channel notification override without touching the others"""
        key = str(guild_id) if guild_id else "@me"
        settings = USER_GUILD_SETTINGS.get(key)
        if settings is None:
            settings = self.patch_guild_settings(guild_id, {})   # empty patch returns current settings
        if settings is None:
            return None
        overrides = clean_overrides(settings.get("channel_overrides"))

        if overrides is None:
            return None
        channel_id = str(channel_id)
        override = overrides.get(channel_id) or {
            "collapsed": False,
            "message_notifications": 3,
            "muted": False,
            "mute_config": None,
            "unread_badges": None,
        }
        override.update(changes)
        overrides[channel_id] = override
        settings = self.patch_guild_settings(guild_id, {"channel_overrides": overrides})
        if settings is None:
            return None
        return True


    def mute_guild(self, mute, guild_id):
        """Mute/unmute guild"""
        body = {"muted": bool(mute), "mute_config": None}
        if mute:
            body["mute_config"] = {"end_time": None, "selected_time_window": 0}
        return self.patch_guild_settings(guild_id, body) is not None


    def mute_channel(self, mute, channel_id, guild_id):
        """Mute/unmute channel or category"""
        changes = {"muted": bool(mute), "mute_config": None}
        if mute:
            changes["mute_config"] = {"end_time": None, "selected_time_window": 0}
        return self.set_override(guild_id, channel_id, changes)


    def mute_dm(self, mute, dm_id):
        """Mute/unmute DM"""
        changes = {"muted": bool(mute), "mute_config": None}
        if mute:
            changes["mute_config"] = {"end_time": None, "selected_time_window": 0}
        return self.set_override(None, dm_id, changes)


    def set_notification_setting_guild(self, setting, guild_id, value=None):
        """Send notification settings for guild"""
        body = None
        for i, ping_option in enumerate(PING_OPTIONS[:-1]):
            if setting == ping_option:
                body = {"message_notifications": i}
                break
        if setting in SUPPRESS_OPTIONS:
            body = {setting: bool(value)}
        if body:
            return self.patch_guild_settings(guild_id, body) is not None
        return False


    def set_notification_setting_channel(self, setting, channel_id, guild_id):
        """Send notification settings for channel or category"""
        try:
            value = min(int(setting), 3)
        except ValueError:
            value = 3   # category/guild default
            for i, ping_option in enumerate(PING_OPTIONS):
                if setting == ping_option:
                    value = i
                    break
        return self.set_override(guild_id, channel_id, {"message_notifications": value})


    def set_channel_flags(self, value, channel_id, guild_id):
        """Change channel flags value in user guild settings, fluxer keeps only new forum post notification bits"""
        return self.set_override(guild_id, channel_id, {"flags": value})


    def set_profile(self, setting, value, guild_id=None, profile=False):   # noqa
        """Change some profile settings, not used in donacord"""
        return


    def get_threads(self, channel_id, number=25, offset=0, archived=None):
        """Get specified number of threads with offset for one forum"""
        # missing in fluxer: muted and joined, joined is guessed from member field
        number = min(number, 25)
        url = f"/v1/channels/{channel_id}/threads/search?sort_by=last_message_time&sort_order=desc&limit={number}&offset={offset}"
        if archived is not None:
            url += f"&archived={str(archived).lower()}"
        if offset == 0:   # check in cache
            for channel in self.threads:
                if channel["channel_id"] == channel_id:
                    return len(channel["threads"]), channel["threads"]
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return 0, []
        if status == 200:
            data = json.loads(data)
            threads = []
            total = data.get("total_results", len(data.get("threads", [])))
            for thread in data.get("threads", []):
                threads.append({
                    "id": thread["id"],
                    "type": thread["type"],
                    "owner_id": thread.get("owner_id"),
                    "name": thread.get("name", "Unknown"),
                    "locked": thread.get("thread_metadata", {}).get("locked", False),
                    "message_count": thread.get("message_count", 0),
                    "timestamp": thread.get("thread_metadata", {}).get("create_timestamp"),
                    "parent_id": thread.get("parent_id"),
                    "suppress_everyone": False,   # no config for threads
                    "suppress_roles": False,
                    "message_notifications": None,
                    "muted": False,   # muted is in gateway events
                    "joined": bool(thread.get("member")),
                })
            if offset == 0:   # save to cache
                for channel in self.threads:
                    if channel["channel_id"] == channel_id:
                        channel["threads"] = threads
                        break
                else:
                    self.threads.append({
                        "channel_id": channel_id,
                        "threads": threads,
                    })
            return total, threads
        log_api_error(data, status, "get_threads")
        return 0, []


    def join_thread(self, thread_id):
        """Join a thread"""
        url = f"/v1/channels/{thread_id}/thread-members/@me"
        data, status = self.request("PUT", url, None, self.header)
        if not status:
            return None
        if status in (200, 204):
            return True
        log_api_error(data, status, "join_thread")
        return False


    def leave_thread(self, thread_id):
        """Leave a thread"""
        url = f"/v1/channels/{thread_id}/thread-members/@me"
        data, status = self.request("DELETE", url, None, self.header)
        if not status:
            return None
        if status in (200, 204):
            return True
        log_api_error(data, status, "leave_thread")
        return False


    def search(self, object_id, channel=False, content=None, channel_id=None, author_id=None, mentions=None, has=None, max_id=None, min_id=None, pinned=None, offset=None):
        """
        Search in specified guild/channel (dm)
        author_id   - (from) user_id
        mentions    - user_id
        has         - link, embed, poll, file, video, image, sound, sticker, forward/snapshot
        max_id      - (before) convert date to (floor) snowflake
        min_id      - (after) convert date to (ceil) snowflake
        channel_id  - (in) channel_id
        pinned      - true, false
        content     - search query
        offset      - starting number, converted to fluxer page number (25 hits per page)
        """
        has = has or []
        for one_has in has:
            if one_has not in SEARCH_HAS_OPTS:
                return 0, []
        pinned = pinned or []
        body = {
            "scope": "current",
            "hits_per_page": 25,
            "page": int(offset or 0) // 25 + 1,
            "sort_by": "timestamp",
            "sort_order": "desc",
        }
        if channel:
            body["context_channel_id"] = object_id
        else:
            body["context_guild_id"] = object_id
        if content:
            body["content"] = content
        for key, items in (("channel_ids", channel_id), ("author_id", author_id), ("mentions", mentions)):
            if items:
                body[key] = [x for x in items if x]
        if has:
            body["has"] = [x.replace("forward", "snapshot") for x in has]
        if max_id and max_id[0]:
            body["max_id"] = max_id[0]
        if min_id and min_id[0]:
            body["min_id"] = min_id[0]
        if "true" in pinned:
            body["pinned"] = True
        elif "false" in pinned:
            body["pinned"] = False
        url = "/v1/search/messages"
        data, status = self.request("POST", url, json.dumps(body), self.header)
        if not status:
            return None, []
        if status == 200:
            data = json.loads(data)
            if data.get("indexing"):
                logger.warning("search: channel is still being indexed, try again later")
                return 0, []
            return data["total"], prepare_messages(data["messages"], have_channel_id=True)
        log_api_error(data, status, "search")
        return 0, []


    def get_my_commands(self):
        """Get my app commands, slash commands are not implemented in fluxer"""
        return self.my_commands, self.my_apps


    def get_guild_commands(self, guild_id):   # noqa
        """Get guild app commands, slash commands are not implemented in fluxer"""
        return [], []


    def send_interaction(self, guild_id, channel_id, session_id, app_id, interaction_type, interaction_data, attachments, message_id=None):   # noqa
        """Send app interaction, interactions are not implemented in fluxer"""
        return False


    def send_vote(self, channel_id, message_id, vote_ids, clear=False):   # noqa
        """Send poll vote or clear my existing votes, polls are not implemented in fluxer"""
        return False


    def block_user(self, user_id, ignore=False):
        """Block specified user"""
        # missing in fluxer: ignore
        if ignore:
            return False
        url = f"/v1/users/@me/relationships/{user_id}"
        data, status = self.request("PUT", url, json.dumps({"type": 2}), self.header)
        if not status:
            return None
        if status in (200, 204):
            return True
        log_api_error(data, status, "block_user")
        return False


    def unblock_user(self, user_id, ignore=False):
        """Unblock specified user, ignoring is missing in fluxer"""
        if ignore:
            return False
        url = f"/v1/users/@me/relationships/{user_id}"
        data, status = self.request("DELETE", url, None, self.header)
        if not status:
            return None
        if status == 204:
            return True
        log_api_error(data, status, "unblock_user")
        return False


    def get_pinned(self, channel_id):
        """Get pinned messages for specified channel"""
        url = f"/v1/channels/{channel_id}/messages/pins?limit=50"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status != 200:
            log_api_error(data, status, "get_pinned")
            return False
        data = json.loads(data)
        messages = []
        for item in data["items"]:
            item["message"].setdefault("channel_id", channel_id)
            messages.append(item["message"])
        return prepare_messages(messages, have_channel_id=True)


    def send_pin(self, channel_id, message_id):
        """Send what message should be pinned in specified channel"""
        url = f"/v1/channels/{channel_id}/pins/{message_id}"
        data, status = self.request("PUT", url, None, self.header)
        if not status:
            return None
        if status == 204:
            return True
        log_api_error(data, status, "send_pin")
        return False


    def search_gifs(self, query):
        """Search gifs from query and return their links with preview"""
        url = f"/v1/gifs/search?q={urllib.parse.quote(query)}&locale=en-US"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return []
        if status == 200:
            gifs = []
            for gif in json.loads(data):
                gifs.append((
                    gif["url"],
                    gif.get("src") or gif.get("proxy_src"),
                ))
            return gifs
        log_api_error(data, status, "search_gifs")
        return []


    def request_attachment_url(self, channel_id, path, custom_name=None):
        """
        Request attachment upload link.
        If file is too large - will return None.
        Return codes:
        0 - OK
        1 - Failed
        2 - File too large
        3 - Network error
        If instance has no presigned uploads, upload is just prepared and the file is sent together with the message
        """
        filename = custom_name or os.path.basename(path)
        size = utils.get_file_size(path)
        content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        plan = {
            "mode": "inline",
            "upload_filename": None,
            "channel_id": channel_id,
            "path": path,
            "name": filename,
            "size": size,
            "content_type": content_type,
        }
        if not self.presigned:
            upload_url = "fluxer-inline://" + uuid.uuid4().hex
            self.pending_uploads[upload_url] = plan
            return {"upload_url": upload_url, "upload_filename": upload_url}, 0
        message_data = json.dumps({
            "attachments": [{
                "id": self.attachment_id,
                "filename": filename,
                "file_size": size,
                "content_type": content_type,
            }],
        })
        self.attachment_id += 1
        data, status = self.request("POST", f"/v1/channels/{channel_id}/attachments", message_data, self.header)
        if not status:
            return None, 3   # network error
        if status == 200:
            upload = json.loads(data)["attachments"][0]
            plan["mode"] = upload["upload_mode"]
            plan["upload_filename"] = upload["upload_filename"]
            if plan["mode"] == "multipart":
                plan["upload_id"] = upload["upload_id"]
                plan["part_size"] = upload["part_size"]
                plan["parts"] = upload["parts"]
                upload_url = upload["parts"][0]["upload_url"]
            else:
                upload_url = upload["upload_url"]
            plan["content_type"] = upload.get("content_type", content_type)
            self.pending_uploads[upload_url] = plan
            return {"upload_url": upload_url, "upload_filename": upload["upload_filename"]}, 0
        if status == 413:
            logger.warning("Failed to get attachment upload link: File too large.")
            return None, 2   # file too large
        log_api_error(data, status, "request_attachment_url")
        return None, 1


    def put_upload(self, upload_url, content, content_type=None, size=None):
        """PUT bytes or file object to upload url, without authorization, returns response status"""
        header = {"User-Agent": self.user_agent}
        if content_type:
            header["Content-Type"] = content_type
        header["Content-Length"] = str(size)
        url = urllib.parse.urlsplit(upload_url)
        target = url.path + (f"?{url.query}" if url.query else "")
        tls = url.scheme != "http"
        connection = self.get_connection(url.hostname, url.port or (443 if tls else 80), timeout=120, tls=tls)
        self.uploading.append((upload_url, connection))
        try:
            connection.request("PUT", target, content, header)
            response = connection.getresponse()
            status = response.status
            if status not in (200, 201, 204):
                log_api_error(safe_read(response), status, "upload_attachment")
            return status
        finally:
            if (upload_url, connection) in self.uploading:
                self.uploading.remove((upload_url, connection))
            connection.close()


    def upload_attachment(self, upload_url, path):
        """Upload a file to provided url, multipart files are sent in parts and then completed"""
        plan = self.pending_uploads.get(upload_url)
        if not plan:
            return False
        if plan["mode"] == "inline":
            return os.path.exists(path)
        try:
            if plan["mode"] == "singlepart":
                with open(path, "rb") as f:
                    status = self.put_upload(upload_url, f, plan["content_type"], plan["size"])
                return status in (200, 201, 204)
            with open(path, "rb") as f:
                for part in plan["parts"]:
                    chunk = f.read(plan["part_size"])
                    if self.put_upload(part["upload_url"], chunk, None, len(chunk)) not in (200, 201, 204):
                        return False
        except (socket.gaierror, TimeoutError):
            return False
        except OSError:   # canceled upload
            return None
        message_data = json.dumps({"uploads": [{"upload_filename": plan["upload_filename"], "upload_id": plan["upload_id"]}]})
        data, status = self.request("POST", f"/v1/channels/{plan["channel_id"]}/attachments/complete", message_data, self.header, timeout=30)
        if status == 200:
            return True
        if status:
            log_api_error(data, status, "upload_attachment_complete")
        return False


    def cancel_uploading(self, url=None):
        """Stop specified upload, or all running uploads"""
        for upload in list(self.uploading):
            upload_url, connection = upload
            if url and upload_url != url:
                continue
            try:
                connection.sock.shutdown(socket.SHUT_RDWR)
                connection.sock.close()
            except Exception:
                logger.debug("Cancel upload: upload socket already closed")
            if upload in self.uploading:
                self.uploading.remove(upload)


    def cancel_attachment(self, attachment_name):
        """Cancel uploaded attachments"""
        for upload_url, plan in list(self.pending_uploads.items()):
            if attachment_name in (plan["upload_filename"], upload_url):
                self.pending_uploads.pop(upload_url)
        return True


    def refresh_attachment_url(self, url):
        """Request refreshed attachment url"""
        message_data = json.dumps({"attachment_urls": [url]})
        url = "/v1/attachments/refresh-urls"
        data, status = self.request("POST", url, message_data, self.header)
        if not status:
            return None
        if status == 200:
            data = json.loads(data)
            if data["refreshed_urls"]:
                return data["refreshed_urls"][0]["refreshed"]
        log_api_error(data, status, "refresh_attachment_url")
        return False


    def send_voice_message(self, channel_id, path, reply_id=None, reply_channel_id=None, reply_guild_id=None, reply_ping=None):
        """Send voice message from file path, file must be ogg"""
        waveform, duration = utils.get_audio_waveform(path)
        if not duration:
            logger.warning(f"Couldn't read voice message file: {path}")
        upload_data, status = self.request_attachment_url(channel_id, path, custom_name="voice-message.ogg")
        if status != 0:
            logger.warning("Cant send voice message, attachment error")
            return False
        uploaded = self.upload_attachment(upload_data["upload_url"], path)
        if not uploaded:
            logger.warning("Cant upload voice message, upload error")
            return False
        message_dict = {
            "content": "",
            "flags": 1 << 13,
            "nonce": generate_nonce(),
        }
        if reply_id and reply_channel_id:
            message_dict["message_reference"] = {
                "message_id": reply_id,
                "channel_id": reply_channel_id,
            }
            if reply_guild_id:
                message_dict["message_reference"]["guild_id"] = reply_guild_id
            if not reply_ping:
                message_dict["allowed_mentions"] = {
                    "parse": ["users", "roles", "everyone"],
                    "replied_user": False,
                }
        voice = (round(duration or 0), waveform)
        attachments = [{"upload_url": upload_data["upload_url"]}]
        ready, files = self.prepare_attachments(attachments, voice=voice)
        if ready:
            message_dict["attachments"] = ready
        url = f"/v1/channels/{channel_id}/messages"
        if files:
            body, content_type, content_len = build_multipart_body(message_dict, files)
            header = self.header.copy()
            header.update({"Content-Type": content_type, "Content-Length": content_len})
            data, status = self.request("POST", url, body, header, timeout=60)
        else:
            data, status = self.request("POST", url, json.dumps(message_dict), self.header)
        if status == 200 and attachments:
            for attachment in attachments:
                self.pending_uploads.pop(attachment.get("upload_url"), None)
        if not status:
            return None
        if status == 200:
            return True
        log_api_error(data, status, "send_voice_message")
        return False


    def check_ring(self, channel_id):
        """Check if user can ring call in DM"""
        url = f"/v1/channels/{channel_id}/call"
        data, status = self.request("GET", url, None, self.header)
        if not status:
            return None
        if status == 200:
            return bool(json.loads(data).get("ringable"))
        log_api_error(data, status, "check_ring")
        return False


    def send_ring(self, channel_id, recipients):
        """Ring private channel recipients if there is an active call"""
        message_data = json.dumps({"recipients": recipients})
        url = f"/v1/channels/{channel_id}/call/ring"
        data, status = self.request("POST", url, message_data, self.header)
        if not status:
            return None
        if status == 204:
            return True
        log_api_error(data, status, "send_ring")
        return False


    def get_invite_url(self, channel_id, max_age, max_uses):
        """Get invite url for specified guild channel"""
        message_dict = {
            "max_age": max_age,
            "max_uses": max_uses,
            "temporary": False,
        }
        url = f"/v1/channels/{channel_id}/invites"
        data, status = self.request("POST", url, json.dumps(message_dict), self.header)
        if not status:
            return None
        if status == 200:
            code = json.loads(data).get("code")
            if code:
                return f"{self.invite_base or "https://" + self.host + "/invite"}/{code}"
            return None
        log_api_error(data, status, "get_invite_url")
        return False


    def get_my_standing(self):
        """Get my account standing and number of active violations"""
        # missing in fluxer: account standing
        return 0, 0   # all good


    def update_activity_session(self, app_id, exe_path, closed, session_id, media_session_id=None, voice_channel_id=None):   # noqa
        """Send update for currently running activity session, missing in fluxer"""
        return False


    def get_voice_regions(self):
        """Get voice regions list"""
        return self.voice_regions


    def get_best_voice_region(self):
        """Get voice regions ranked by latency, missing in fluxer"""
        return self.ranked_voice_regions


    def get_detectable_apps(self, save_dir, etag=None):   # noqa
        """Get list of detectable applications for game detection, missing in fluxer"""
        return None, etag


    def get_stats(self, ping=True):
        """Get API stats"""
        if ping:
            ping_time = time.monotonic()
            self.get_my_id()
            ping_time = round(time.monotonic() - ping_time, 3)
            return self.total_requests, ping_time
        return self.total_requests, None


    def get_pfp(self, user_id, avatar_id, size=None, img_type="webp", save_path=None, keepalive=False, retry=True):
        """Download pfp for specified user, default avatars are downloaded from static cdn"""
        default = not avatar_id
        if default:
            avatar_id = int(user_id) % 6
        if not save_path:
            save_path = peripherals.temp_path
        destination = os.path.join(os.path.expanduser(save_path), f"{avatar_id}.{img_type if not default else "png"}")
        if os.path.exists(destination):
            return destination

        header = {"Origin": f"https://{self.host}", "User-Agent": self.user_agent}
        if default:
            host, port = self.static_host, self.static_port
            url = f"{self.static_prefix}/avatars/{avatar_id}.png"
        else:
            host, port = self.cdn_host, self.cdn_port
            url = f"{self.cdn_prefix}/avatars/{user_id}/{avatar_id}.{img_type}"
            if size is not None:
                size = min(max(size, 16), 4096)
            if size:
                url += f"?size={size}"
        response, connection, data = self.download_cdn(host, port, url, header, keepalive)
        if not response:
            if retry:
                time.sleep(RETRY_DELAY)
                return self.get_pfp(user_id, None if default else avatar_id, size, img_type, save_path, keepalive, False)
            return None

        if response.status == 200:
            try:
                with open(destination, "wb") as f:
                    f.write(data)
            except Exception:
                if os.path.exists(destination):
                    os.remove(destination)
                destination = None
            if destination and os.path.exists(destination) and os.path.getsize(destination) == 0:
                os.remove(destination)
                destination = None
            if not keepalive:
                connection.close()
            if not destination and retry:
                time.sleep(RETRY_DELAY)
                return self.get_pfp(user_id, None if default else avatar_id, size, img_type, save_path, keepalive, False)
            return destination
        log_api_error(data, response.status, "get_pfp")
        if not keepalive:
            connection.close()
        return False


    def get_emoji(self, emoji_id, size=None, img_type="webp", cache=peripherals.temp_path, keepalive=False, retry=True):
        """Download image for specified custom emoji"""
        destination = os.path.join(os.path.expanduser(cache), f"{emoji_id}.{img_type}")
        if not os.path.exists(os.path.dirname(destination)):
            os.makedirs(os.path.dirname(destination))
        if os.path.exists(destination):
            return destination

        url = f"{self.cdn_prefix}/emojis/{emoji_id}.{img_type}"
        if size:
            url += f"?size={size}"
        header = {"Origin": f"https://{self.host}", "User-Agent": self.user_agent}
        response, connection, data = self.download_cdn(self.cdn_host, self.cdn_port, url, header, keepalive)
        if not response:
            if retry:
                time.sleep(RETRY_DELAY)
                return self.get_emoji(emoji_id, size, img_type, cache, keepalive, False)
            return None

        if response.status == 200:
            try:
                with open(destination, "wb") as f:
                    f.write(data)
            except Exception:
                if os.path.exists(destination):
                    os.remove(destination)
                destination = None
            if destination and os.path.exists(destination) and os.path.getsize(destination) == 0:
                os.remove(destination)
                destination = None
            if not keepalive:
                connection.close()
            if not destination and retry:
                time.sleep(RETRY_DELAY)
                return self.get_emoji(emoji_id, size, img_type, cache, keepalive, False)
            return destination
        log_api_error(data, response.status, "get_emoji")
        if not keepalive:
            connection.close()
        return False


    def get_file(self, url, save_path, file_name=None, cache=False, keepalive=False, retry=True):
        """Download file from fluxer, authorization is sent only to the api host"""
        save_path = os.path.expanduser(save_path)
        if not os.path.exists(save_path):
            os.makedirs(save_path)
        if file_name and cache:
            destination = os.path.join(save_path, file_name)
            if os.path.exists(destination):
                return destination

        url_object = urllib.parse.urlsplit(url)
        if not file_name:
            file_name = os.path.basename(url_object.path)
        header = {"User-Agent": self.user_agent}
        if url_object.hostname == self.api_host:
            header["Authorization"] = self.token
        target = url_object.path + (f"?{url_object.query}" if url_object.query else "")
        response, connection, data = self.download_cdn(url_object.hostname, url_object.port or 443, target, header, keepalive, timeout=10)
        if not response:
            if retry:
                time.sleep(RETRY_DELAY)
                return self.get_file(url, save_path, file_name, cache, keepalive, False)
            return None

        if response.status == 200:
            extension = (response.getheader("Content-Type") or "application/octet-stream").split("/")[-1].replace("jpeg", "jpg")
            destination = os.path.join(save_path, file_name)
            if os.path.splitext(destination)[-1] == "":
                destination = destination + "." + extension
            try:
                with open(destination, "wb") as f:
                    f.write(data)
            except Exception:   # failsafe
                if os.path.exists(destination):
                    os.remove(destination)
                destination = None
            if destination and os.path.exists(destination) and os.path.getsize(destination) == 0:
                os.remove(destination)
                destination = None
            if not keepalive:
                connection.close()
            if not destination and retry:
                time.sleep(RETRY_DELAY)
                return self.get_file(url, save_path, file_name, cache, keepalive, False)
            return destination
        log_api_error(data, response.status, "get_file")
        if connection:
            connection.close()
        return None


    def download_cdn(self, host, port, path, header, keepalive, timeout=CONNECTION_TIMEOUT):
        """Perform GET on cdn host, returns response, connection (None for keepalive) and body"""
        if keepalive:
            response, data = self.request_cdn_keepalive("GET", host, port, path, headers=header, timeout=timeout)
            return response, None, data
        connection = None
        try:
            connection = self.get_connection(host, port, timeout=timeout)
            connection.request("GET", path, None, header)
            response = connection.getresponse()
            return response, connection, response.read()
        except (BrokenPipeError, ConnectionResetError, http.client.RemoteDisconnected, socket.gaierror, TimeoutError) as e:
            if connection:
                connection.close()
            logger.error(f"download_cdn error: {e}")
            return None, None, None


    def request_cdn_keepalive(self, method, host, port, path, body=None, headers=None, timeout=CONNECTION_TIMEOUT):
        """Download file from fluxer with proper header, using keepalive connection"""
        with self.cdn_connection_lock:
            now = int(time.monotonic())
            if not self.cdn_connection:
                self.cdn_connection = self.get_connection(host, port, timeout=timeout)
            if now - self.cdn_connection_last_use > MAX_CONNECTION_AGE or self.cdn_connection.sock is None or host != self.cdn_connection.host:
                try:
                    self.cdn_connection.close()
                except Exception:
                    pass
                self.cdn_connection = self.get_connection(host, port, timeout=timeout)
            self.cdn_connection_last_use = time.monotonic()
            try:
                try:
                    self.cdn_connection.request(method, path, body, headers)
                    response = self.cdn_connection.getresponse()
                    return response, response.read()
                except (BrokenPipeError, ConnectionResetError, http.client.RemoteDisconnected, TimeoutError):
                    # server closed keepalive
                    try:
                        self.cdn_connection.close()
                    except Exception:
                        pass
                    self.cdn_connection = self.get_connection(host, port)
                    self.cdn_connection.request(method, path, body, headers)
                    response = self.cdn_connection.getresponse()
                    return response, response.read()
            except Exception as e:   # connection is probably unusable so remove it
                try:
                    self.cdn_connection.close()
                except Exception:
                    pass
                self.cdn_connection = None
                logger.error("get_file " + f"Network error: {e}")
                return None, None



    # SENSITIVE
    def set_channel_permissions(self, channel_id, user_id, allow="0", deny="0", overwrite_type=1):
        """Set or update user permission overwrite for a channel"""
        payload = {
            "id": str(user_id),
            "type": overwrite_type,
            "allow": str(allow),
            "deny": str(deny),
        }
        url = f"/v1/channels/{channel_id}/permissions/{user_id}"
        data, status = self.request("PUT", url, json.dumps(payload), self.header)
        if not status:
            return None
        if status == 204:
            return True
        log_api_error(data, status, "set_channel_permissions")
        return False


    def clear_channel_permissions(self, channel_id, user_id):
        """Remove user permission overwrites for a channel"""
        url = f"/v1/channels/{channel_id}/permissions/{user_id}"
        data, status = self.request("DELETE", url, None, self.header)
        if not status:
            return None
        if status == 204:
            return True
        log_api_error(data, status, "clear_channel_permissions")
        return False



    # BOT STUFF, fluxer has no application commands or interactions yet
    def bot_register_command(self, command, guild_id=None, is_json=False):   # noqa
        """Register command for this bot, not implemented in fluxer"""
        return False


    def bot_update_command(self, command, command_id, guild_id=None, resource=None):   # noqa
        """Update command for this bot, not implemented in fluxer"""
        return False


    def bot_delete_command(self, command_id, guild_id=None):   # noqa
        """Delete command for this bot, not implemented in fluxer"""
        return False


    def bot_respond_interaction(self, response_type, interaction, interaction_id, interaction_token):   # noqa
        """Respond to interaction, not implemented in fluxer"""
        return False


    def bot_edit_interaction(self, interaction, interaction_token):   # noqa
        """Edit already sent interaction, not implemented in fluxer"""
        return False


    def bot_delete_interaction(self, interaction_token):   # noqa
        """Delete already sent interaction, not implemented in fluxer"""
        return False
