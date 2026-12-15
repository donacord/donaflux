import gc
import logging
import random
import socket
import ssl
import struct
import sys
import threading
import time
import urllib.parse
from datetime import datetime, timezone

try:
    import orjson as json
except ImportError:
    try:
        import ujson as json
    except ImportError:
        import json

import websocket
from donacord import debug
from donacord.perms import compute_member_list_id

from fluxer_discord import USER_GUILD_SETTINGS, settings_to_proto
from fluxer_message import is_relevant_message, prepare_message

LOCAL_MEMBER_COUNT = 50   # members per guild, CPU and RAM intensive
LOCAL_VOICE_PRESENCE_LIMIT = 20   # per channel, slightly RAM intensive
LIMIT_SUBSCRIBED_THREADS = 3   # threads per guild
LIMIT_MENTION_CACHE = 30
LIMIT_USERS_CACHE = 2000
MEMBER_LIST_RANGE = [[0, 99]]
DEFAULT_CAPABILITIES = 1 << 2   # CHANNEL_THREADS
logger = logging.getLogger(__name__)
status_unpacker = struct.Struct("!H")


def is_muted(settings):
    """Check if fluxer settings object is muted and mute has not expired"""
    if not settings.get("muted"):
        return False
    try:
        timestamp = (settings.get("mute_config") or {}).get("end_time")
        end_time = datetime.fromisoformat(timestamp)
    except (ValueError, TypeError):
        end_time = None
    return not (end_time and end_time < datetime.now(timezone.utc))


class Gateway():
    """Methods for fetching and sending data to Fluxer gateway through websocket"""

    def __init__(self, token, api, gateway, client_prop, user_agent, proxy=None, capablities=None):
        # api is (hostname, port, tls) and gateway is (hostname, port, tls, path prefix) from fluxer_discord.get_hosts(), gateway can be None
        self.api = api
        self.hostname, self.port, self.tls = api
        self.host = self.hostname if self.port == (443 if self.tls else 80) else f"{self.hostname}:{self.port}"
        self.gateway_host = gateway
        self.user_agent = user_agent
        self.header = [
            "Connection: keep-alive, Upgrade",
            f"User-Agent: {user_agent}",
        ]
        self.capabilities = None
        if capablities is not None:
            try:
                self.capabilities = int(capablities)
            except ValueError:
                pass

        self.extensions = []
        self.client_prop = client_prop
        self.init_time = time.time() * 1000
        self.token = token
        self.proxy = proxy
        self.bot = self.token.startswith("Bot")
        self.run = True
        self.stop_event = threading.Event()
        self.wait = False
        self.state = 0
        self.ws = None
        self.heartbeat_received = True
        self.heartbeat_sent_time = 0
        self.sequence = None
        self.resume_gateway_url = ""
        self.session_id = ""
        self.clear_ready_vars()
        self.want_member_list = False
        self.want_summaries = True
        self.active_channel = None
        self.messages_buffer = []
        self.typing_buffer = []
        self.msg_ack_buffer = []
        self.threads_buffer = []
        self.call_buffer = []
        self.reconnect_requested = False
        self.status_changed = False
        self.dm_activities_changed = False
        self.roles_changed = False
        self.user_settings_proto = None
        self.proto_changed = False
        self.legacy = False   # no spacebar quirks in fluxer
        self.activities = []
        self.activities_changed = []
        self.subscribed_activities = []
        self.subscribed_activities_changed = []
        self.subscribed_channels = []
        self.channel_cache = []
        self.emojis = []
        self.stickers = []
        self.token_update = None
        self.user_update = None
        self.guild_roles_changed = None
        self.premium = 0
        self.error = None
        self.querying_members = False
        self.member_query_results = []
        self.resumable = False
        self.consecutive_errors = 0
        self.buckets_evph = {}
        self.buckets_msgph = {}
        self.last_cleaned_bucket_evph = 0
        self.last_cleaned_bucket_msgph = 0
        self.gateway_ping_time = 0
        self.start_time = time.monotonic()
        threading.Thread(target=self.thread_guard, daemon=True, args=()).start()


    def clear_ready_vars(self):
        """Clear local variables when new READY event is received"""
        self.ready = False
        self.my_status = {}
        self.dm_activities = []
        self.guilds_changed = True
        self.guilds = []
        self.roles = []
        self.member_roles = []
        self.read_state = {}
        self.subscribed = []
        self.dms = []
        self.dms_id = []
        self.dm_nicks = {}
        self.blocked = []
        self.my_roles = []
        self.guilds_changed = False
        self.voice_gateway_data = {}
        self.voice_gateway_data_ready = 0
        self.voice_states = {}
        self.should_redraw_tree = None
        self.mention_cache = {}
        self.users_cache = {}
        self.thread_cache = {}   # {thread_id: (guild_id, thread_obj)}


    def load_extensions(self, extensions):
        """Load already initialized extensions from app class"""
        self.extensions = extensions
        self.extension_cache = {}


    def execute_extensions_method_nochain(self, method_name, *args, cache=False):
        """Execute specific method for each extension if extension has this method, without chaining"""
        if not self.extensions:
            return args

        if cache:
            methods = self.extension_cache.get(method_name)
            if methods is None:
                methods = [m for ext in self.extensions if callable(m := getattr(ext, method_name, None))]
            self.extension_cache[method_name] = methods
        else:
            methods = [m for ext in self.extensions if callable(m := getattr(ext, method_name, None))]

        for method in methods:
            try:
                method(*args)
            except Exception:
                name = method.__self__.EXT_SOURCE.strip("/").split("/")[-1]
                logger.error(
                    f"Extension {name} errored in {method_name}, it will keep running but this should be fixed!\n"
                    f"  If many more errors appear, disable it until the bug is fixed",
                    exc_info=True,
                )


    def execute_extensions_method_first(self, method_name, *args, cache=False):
        """Execute specific method for each extension, without chaining, stop on first positive result"""
        if not self.extensions:
            return None
        result = False

        if cache:
            methods = self.extension_cache.get(method_name)
            if methods is None:
                methods = [m for ext in self.extensions if callable(m := getattr(ext, method_name, None))]
            self.extension_cache[method_name] = methods
        else:
            methods = [m for ext in self.extensions if callable(m := getattr(ext, method_name, None))]

        for method in methods:
            try:
                result = method(*args)
            except Exception:
                name = method.__self__.EXT_SOURCE.strip("/").split("/")[-1]
                logger.error(
                    f"Extension {name} errored in {method_name}, it will keep running but this should be fixed!\n"
                    f"  If many more errors appear, disable it until the bug is fixed",
                    exc_info=True,
                )
                continue
            if result:
                break
        return result


    def thread_guard(self):
        """Check if reconnect is requested and run reconnect thread if its not running"""
        while self.run:
            if self.reconnect_requested:
                self.reconnect_requested = False
                if not self.reconnect_thread.is_alive():
                    self.reconnect_thread = threading.Thread(target=self.reconnect, daemon=True, args=())
                    self.reconnect_thread.start()
            time.sleep(0.5)


    def connect_ws(self, resume=False):   # noqa
        """Connect to websocket"""
        parts = urllib.parse.urlsplit(self.gateway_url)
        query = dict(urllib.parse.parse_qsl(parts.query))
        query.update({"v": "1", "encoding": "json"})   # no compression
        gateway_url = urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, urllib.parse.urlencode(query), ""))

        tls = not gateway_url.startswith("ws://")   # plain ws:// is used for local instances
        try:
            sslopt = {}
            if tls:
                if sys.platform == "darwin":
                    import certifi
                    ssl_context = ssl.create_default_context(cafile=certifi.where())
                else:
                    ssl_context = ssl.create_default_context()
                ssl_context.minimum_version = ssl.TLSVersion.TLSv1_2
                sslopt = {"context": ssl_context}
            self.ws = websocket.WebSocket(sslopt=sslopt)
            if self.proxy:
                proxy = urllib.parse.urlsplit(self.proxy)
                scheme = proxy.scheme
                self.ws.connect(
                    gateway_url,
                    header=self.header,
                    proxy_type="socks5h" if scheme == "socks5" else "http" if scheme == "https" else scheme,
                    http_proxy_host=proxy.hostname,
                    http_proxy_port=proxy.port,
                    http_proxy_auth=(proxy.username, proxy.password) if proxy.username else None,
                )
            else:
                self.ws.connect(gateway_url, header=self.header)
        except (websocket._exceptions.WebSocketException, OSError) as e:
            return e


    def stop(self):
        """Stop gateway"""
        self.run = False
        self.stop_event.set()
        self.disconnect_ws()


    def disconnect_ws(self, timeout=2, status=1000):
        """Close websocket with timeout"""
        if self.ws:
            try:
                self.ws.settimeout(timeout)
                self.ws.close(status=status)
                logger.info(f"Disconnected with status code {status}")
            except Exception as e:
                logger.warning(f"Error closing websocket: {e}")
            finally:
                self.ws = None


    def connect(self):
        """Create initial connection to Fluxer gateway"""
        if not self.gateway_host:
            sys.exit("Gateway endpoint is not known for this instance. Exiting...")
        hostname, port, tls, prefix = self.gateway_host
        port_suffix = "" if port == (443 if tls else 80) else f":{port}"
        self.gateway_url = f"{"wss" if tls else "ws"}://{hostname}{port_suffix}{prefix}"
        error = self.connect_ws()
        if error:
            sys.exit(f"Failed to connect to gateway. Error: {error}. Exiting...")
        self.state = 1
        self.heartbeat_interval = int(json.loads(self.ws.recv())["d"]["heartbeat_interval"])
        self.receiver_thread = threading.Thread(target=self.receiver, daemon=True)
        self.receiver_thread.start()
        self.heartbeat_thread = threading.Thread(target=self.send_heartbeat, daemon=True)
        self.heartbeat_thread.start()
        self.reconnect_thread = threading.Thread()
        self.authenticate()


    def send(self, request):
        """Send data to gateway"""
        try:
            self.ws.send(json.dumps(request))
        except (websocket._exceptions.WebSocketException, OSError):
            self.reconnect_requested = True
        except ValueError:
            return


    def add_member_roles(self, guild_id, user_id, roles, nick=None, nonce=None):
        """Add member-role pair to corresponding guild, number of users per guild is limited"""
        num = -1
        for num, guild in enumerate(self.member_roles):
            if guild["guild_id"] == guild_id:
                break
        else:
            self.member_roles.append({
                "guild_id": guild_id,
                "members": [],
            })
            num += 1
        for member in self.member_roles[num]["members"]:
            if member["user_id"] == user_id:
                return
        self.member_roles[num]["members"].insert(0, {
            "user_id": user_id,
            "roles": roles,
            "nick": nick,
        })
        if len(self.member_roles[num]["members"]) > LOCAL_MEMBER_COUNT:
            self.member_roles[num]["members"].pop(-1)
        if not self.roles_changed:
            self.roles_changed = nonce or True


    def cache_users(self, users):
        """Remember partial users, to fill events with only user_id"""
        for user in users:
            if "username" in user:
                if len(self.users_cache) > LIMIT_USERS_CACHE:
                    del self.users_cache[next(iter(self.users_cache))]
                self.users_cache[user["id"]] = user


    def get_user_names(self, user_id, member=None):
        """Get (username, global_name, nick) from member object with fallback to cache"""
        nick = None
        user = None
        if member:
            nick = member.get("nick")
            user = member.get("user")
        if not user or "username" not in user:
            user = self.users_cache.get(user_id)
        if user:
            return user.get("username"), user.get("global_name"), nick
        return None, None, nick


    def process_hidden_channels(self):
        """Fluxer has no hidden or opt-in channels"""
        for guild in self.guilds:
            guild.pop("opt_in_channels", None)
            for channel in guild["channels"]:
                channel["hidden"] = False


    def process_one_guild_channel_overrides(self, channel_overrides, guild_num, guild_message_notifications):
        """Process channel_overrides for one guild"""
        # convert to discord-like object
        if isinstance(channel_overrides, dict):
            channel_overrides_conv = list(channel_overrides.items())
        else:
            channel_overrides_conv = [(x["channel_id"], x) for x in channel_overrides or []]

        # first pass to get values and process message_notifications for categories
        for channel_id, channel in channel_overrides_conv:
            for channel_num, channel_g in enumerate(self.guilds[guild_num]["channels"]):
                if channel_g["id"] == channel_id:
                    break
            else:
                continue
            self.guilds[guild_num]["channels"][channel_num].update({
                "message_notifications": channel.get("message_notifications", 3),
                "muted": is_muted(channel),
                "hidden": False,
                "collapsed": channel.get("collapsed", False),
                "flags": 0,   # only for forum notifications
            })

        # second pass to process message_notifications for categories
        for channel in self.guilds[guild_num]["channels"]:
            if channel["type"] == 4 and ("message_notifications" not in channel or channel["message_notifications"] == 3):   # category with server defaults notifications
                channel["message_notifications"] = 10 + guild_message_notifications

        # third pass to process message_notifications for channels
        for channel in self.guilds[guild_num]["channels"]:
            if channel["type"] != 4 and ("message_notifications" not in channel or channel["message_notifications"] == 3):   # channel with category defaults notifications
                category_id = channel["parent_id"]
                for category in self.guilds[guild_num]["channels"]:
                    if category["id"] == category_id:
                        category_message_notifications = category["message_notifications"]
                        if category_message_notifications >= 10:
                            category_message_notifications -= 10
                        break
                else:
                    category_message_notifications = guild_message_notifications
                channel["message_notifications"] = 10 + category_message_notifications


    def apply_guild_settings(self, settings):
        """Apply fluxer user guild settings object to guild or DMs, and save it for fluxer_discord"""
        guild_id = settings.get("guild_id")
        USER_GUILD_SETTINGS[str(guild_id) if guild_id else "@me"] = settings
        if guild_id:
            for guild_num, guild_g in enumerate(self.guilds):
                if guild_g["guild_id"] == guild_id:
                    break
            else:
                return
            message_notifications = settings.get("message_notifications", 0)
            if message_notifications == 3:
                message_notifications = 0
            self.guilds[guild_num].update({
                "suppress_everyone": settings.get("suppress_everyone", False),
                "suppress_roles": settings.get("suppress_roles", False),
                "message_notifications": message_notifications,
                "muted": is_muted(settings),
            })
            # reset all channels to defaults then apply overrides
            for channel in self.guilds[guild_num]["channels"]:
                channel["hidden"] = False
                channel["muted"] = False
                channel["message_notifications"] = 3
                channel["flags"] = 0
            self.process_one_guild_channel_overrides(settings.get("channel_overrides"), guild_num, message_notifications)
            self.process_hidden_channels()
        else:
            for dm_g in self.dms:
                dm_g.pop("message_notifications", None)   # reset to default
                dm_g.pop("muted", None)
            if isinstance(settings.get("channel_overrides"), dict):
                channel_overrides_conv = list(settings.get("channel_overrides").items())
            else:
                channel_overrides_conv = [(x["channel_id"], x) for x in settings.get("channel_overrides") or []]
            for channel_id, override in channel_overrides_conv:
                for dm_num, dm_g in enumerate(self.dms):
                    if dm_g["id"] == channel_id:
                        break
                else:
                    continue
                self.dms[dm_num].update({
                    "message_notifications": override.get("message_notifications", 3),
                    "muted": is_muted(override),
                })
        self.guilds_changed = True


    def convert_channel(self, channel):
        """Convert fluxer guild channel to donacord channel"""
        ch_type = channel["type"]
        topic = channel.get("topic")
        if ch_type == 998 and not topic:
            topic = channel.get("url")
        data = {
            "id": channel["id"],
            "type": ch_type,
            "name": channel.get("name", "Unknown"),
            "topic": topic,
            "parent_id": channel.get("parent_id"),
            "position": channel.get("position", 0),
            "permission_overwrites": channel.get("permission_overwrites", []),
            "hidden": False,
        }
        if channel.get("rate_limit_per_user"):
            data["rate_limit"] = channel["rate_limit_per_user"]
        if ch_type == 2:
            data["user_limit"] = channel.get("user_limit", 0)   # 0 means no limit
        return data


    def get_thread_notifications(self, thread):
        """Get message_notifications for thread from member flags or parent"""
        flags = (thread.get("member") or {}).get("flags", 0)
        if flags & (1 << 1):   # all
            return 0
        if flags & (1 << 2):   # mention
            return 1
        if flags & (1 << 3):   # all
            return 2
        for guild in self.guilds:   # follow parent setting
            if guild["guild_id"] == thread.get("guild_id"):
                for channel in guild["channels"]:
                    if channel["id"] == thread.get("parent_id"):
                        notifications = channel.get("message_notifications", 0)
                        return notifications - 10 if notifications >= 10 else min(notifications, 2)
        return 0


    def convert_thread(self, thread):
        """Convert fluxer thread to donacord thread"""
        metadata = thread.get("thread_metadata", {})
        member = thread.get("member")
        converted = {
            "id": thread["id"],
            "type": thread["type"],
            "owner_id": thread.get("owner_id"),
            "name": thread.get("name", "Unknown"),
            "locked": metadata.get("locked", False),
            "message_count": thread.get("message_count", 0),
            "timestamp": metadata.get("create_timestamp"),
            "parent_id": thread.get("parent_id"),
            "suppress_everyone": False,   # no config for threads
            "suppress_roles": False,
            "message_notifications": self.get_thread_notifications(thread) if member else None,
            "muted": bool(member and member.get("muted")),
            "joined": bool(member),
        }
        self.thread_cache[thread["id"]] = (thread.get("guild_id"), converted)
        return converted


    def add_guild(self, guild):
        """Process received guild object and add guild to the guilds channels, roles, threads, emojis and stickers lists"""
        if guild.get("unavailable"):
            return
        guild_id = guild["id"]
        properties = guild.get("properties", guild)

        # channels
        guild_channels = [self.convert_channel(x) for x in guild.get("channels", [])]

        # roles
        guild_roles = []
        base_permissions = 0
        for role in guild.get("roles", []):
            if role["id"] == guild_id:
                base_permissions = role.get("permissions", 0)
            guild_roles.append({
                "id": role["id"],
                "name": role.get("name", "Unknown"),
                "color": role.get("color", 0),
                "position": role.get("position", 0),   # for sorting
                "hoist": role.get("hoist", False),   # separated from online members
                "permissions": role.get("permissions", "0"),
            })
        guild_roles = sorted(guild_roles, key=lambda x: x.get("position", 0), reverse=True)
        guild_roles = sorted(guild_roles, key=lambda x: not bool(x.get("color")))
        self.roles.append({
            "guild_id": guild_id,
            "roles": guild_roles,
        })

        # guild
        self.guilds.append({
            "guild_id": guild_id,
            "owned": self.my_id == properties.get("owner_id"),
            "name": properties.get("name", "Unknown"),
            "description": properties.get("description"),   # missing in fluxer
            "member_count": guild.get("member_count", 0),
            "channels": guild_channels,
            "base_permissions": base_permissions,
            "community": False,   # fluxer has no community guilds
            "premium": properties.get("premium_tier", 0),   # missing in fluxer
            "opt_in_channels": True,
        })

        # threads
        threads = []
        for thread in guild.get("threads", []):
            thread.setdefault("guild_id", guild_id)
            threads.append(self.convert_thread(thread))
        self.threads_buffer.append({
            "op": "THREAD_UPDATE",
            "guild_id": guild_id,
            "threads": threads,
        })

        # emojis
        guild_emojis = []
        for emoji in guild.get("emojis", []):
            if not emoji.get("available", True):
                continue
            if emoji.get("animated"):
                guild_emojis.append((emoji["id"], emoji["name"], True))
            else:
                guild_emojis.append((emoji["id"], emoji["name"]))
        self.emojis.append({
            "guild_id": guild_id,
            "guild_name": properties.get("name", "Unknown"),
            "emojis": guild_emojis,
        })

        # stickers
        self.stickers.append({
            "pack_id": guild_id,
            "pack_name": properties.get("name", "Unknown"),
            "stickers": [{"id": x["id"], "name": x["name"]} for x in guild.get("stickers", []) if x.get("available", True)],
        })

        # voice states
        for state in guild.get("voice_states", []):
            self.update_voice_channel_state(state)


    def remove_guild(self, guild_id):
        """Remove guild with its roles, emojis and stickers from local lists"""
        self.guilds = [x for x in self.guilds if x["guild_id"] != guild_id]
        self.roles = [x for x in self.roles if x["guild_id"] != guild_id]
        self.emojis = [x for x in self.emojis if x["guild_id"] != guild_id]
        self.stickers = [x for x in self.stickers if x["pack_id"] != guild_id]
        self.my_roles = [x for x in self.my_roles if x["guild_id"] != guild_id]


    def set_my_roles(self, guild):
        """Find my member in guild object and save my roles and nick"""
        roles = []
        nick = None
        for member in guild.get("members", []):
            if member.get("user", {}).get("id") == self.my_id:
                roles = member.get("roles", [])
                nick = member.get("nick")
                break
        self.my_roles.append({
            "guild_id": guild["id"],
            "roles": roles,
            "nick": nick,
        })


    def add_dm(self, dm, data=None):   # noqa
        """Process received dm channel object and add it to dms list"""
        channel_id = dm["id"]

        recipients = []
        for recipient in dm.get("recipients", []):
            recipients.append({
                "id": recipient["id"],
                "username": recipient.get("username", "Unknown"),
                "global_name": recipient.get("global_name"),
            })
        if not recipients and dm.get("recipient_ids"):
            for recipient_id in dm["recipient_ids"]:
                user = self.users_cache.get(recipient_id)
                if user:
                    recipients.append({
                        "id": recipient_id,
                        "username": user["username"],
                        "global_name": user.get("global_name"),
                    })
        recipients.append(self.my_user_data)

        name = None
        if dm.get("name"):   # for group dm
            name = dm["name"]
        elif "owner_id" in dm:   # unnamed group DM
            # first isolate owner
            owner_name = "Unknown"
            for recipient in recipients:
                if recipient["id"] == dm["owner_id"]:
                    owner_name = recipient["global_name"] or recipient["username"]
            # then build list of members names
            names = []
            for recipient in recipients:
                if recipient["id"] != dm["owner_id"]:
                    names.append(recipient["global_name"] or recipient["username"])
            if names:
                name = f"{owner_name}; {", ".join(names)}"
            else:
                name = f"{owner_name}'s Group"
        elif recipients:   # regular DM
            name = recipients[0]["global_name"] or recipients[0]["username"]
        if not name:
            name = "Unknown DM"

        last_message_id = dm.get("last_message_id", 0)
        if last_message_id is None:
            last_message_id = 0

        new_dm = {
            "id": dm["id"],
            "type": dm["type"],
            "recipients": recipients,
            "name": name,
            "is_spam": None,   # missing in fluxer
            "is_request": None,   # missing in fluxer
            "muted": False,
            "last_message_id": int(last_message_id),
            "avatar": dm.get("icon"),
        }
        for num, dm_old in enumerate(self.dms):
            if dm_old["id"] == channel_id:
                new_dm["muted"] = dm_old.get("muted", False)
                for key in ("message_notifications",):
                    if key in dm_old:
                        new_dm[key] = dm_old[key]
                self.dms[num] = new_dm
                break
        else:
            self.dms.append(new_dm)


    def update_thread_member(self, data):
        """Update this member in all thread member lists for this server"""
        guild_id = data["guild_id"]
        for guild in self.activities:
            if guild[0] == guild_id and guild[1]:
                break
        else:
            return
        ready_member = None
        user_id = data["user"]["id"]
        status_changed = None

        for channel_id, channel in guild[1].items():
            if not isinstance(channel_id, str):   # taking only threads
                continue
            for num, member_ch in enumerate(channel[1]):
                if member_ch.get("id") == user_id:
                    break
            else:
                continue
            if not ready_member:
                ready_member = {
                    "status": data["status"],
                    "custom_status": data.get("custom_status").get("text") if data.get("custom_status") else None,
                    "activities": [],
                }

            if status_changed is None:
                status_changed = (channel[1][num].get("status") == "offline") != (data["status"] == "offline")
            channel[1][num].update(ready_member)
            if status_changed:
                members = [u for u in channel[1] if "group" not in u]
                online = [u for u in members if u.get("status") in ("online", "idle", "dnd")]
                offline = [u for u in members if u.get("status") not in ("online", "idle", "dnd")]
                grouped = []
                if online:
                    online.sort(key=lambda x: x.get("global_name") or x["username"])
                    grouped.append({"group": "online", "count": len(online)})
                    grouped.extend(online)
                if offline:
                    offline.sort(key=lambda x: x.get("global_name") or x["username"])
                    grouped.append({"group": "offline", "count": len(offline)})
                    grouped.extend(offline)
                channel[1][:] = grouped


    def set_my_user_data(self, data):
        """Set my user data from user object"""
        if data.get("bot"):
            extra_data = None
        else:
            extra_data = {
                "avatar": data.get("avatar"),
                "avatar_decoration_data": None,   # missing in fluxer
                "discriminator": data.get("discriminator"),
                "flags": data.get("flags"),
                "premium_type": data.get("premium_type"),
            }
        self.my_user_data = {
            "id": data["id"],
            "guild_id": None,
            "username": data["username"],
            "global_name": data.get("global_name"),
            "nick": None,
            "bio": data.get("bio"),
            "pronouns": data.get("pronouns"),
            "joined_at": None,
            "tag": None,   # missing in fluxer
            "bot": data.get("bot"),
            "extra": extra_data,
            "roles": None,
        }


    def update_voice_channel_state(self, state):
        """Track who is in which voice channel for tree channels"""
        user_id = state["user_id"]
        channel_id = state.get("channel_id")
        guild_id = state.get("guild_id")
        if channel_id:
            username, global_name, nick = self.get_user_names(user_id, state.get("member"))
            if user_id == self.my_id:
                username = self.my_user_data["username"]
                global_name = self.my_user_data.get("global_name")
                nick = self.my_user_data.get("nick")
            if channel_id not in self.voice_states:
                self.voice_states[channel_id] = {}
            if user_id not in self.voice_states[channel_id]:
                self.voice_states[channel_id][0] = self.voice_states[channel_id].get(0, 0) + 1
            if len(self.voice_states[channel_id]) - 1 <= LOCAL_VOICE_PRESENCE_LIMIT:
                self.voice_states[channel_id][user_id] = (
                    username or "Unknown",
                    global_name,
                    nick,
                    state.get("self_mute", False) or state.get("mute", False),
                    state.get("self_video", False),
                )
        else:
            for channel_id, voice_users in self.voice_states.items():   # search for channel and user
                if user_id not in voice_users:
                    continue
                self.voice_states[channel_id][0] = self.voice_states[channel_id].get(0, 0) - 1
                del self.voice_states[channel_id][user_id]
                break
        self.should_redraw_tree = guild_id if guild_id else -1


    def add_presence(self, presence):
        """Process fluxer presence object"""
        user_id = presence["user"]["id"]
        ready = {
            "id": user_id,
            "status": presence.get("status"),
            "custom_status": presence.get("custom_status").get("text") if presence.get("custom_status") else None,
            "activities": [],   # missing in fluxer
        }
        guild_id = presence.get("guild_id")
        if guild_id:
            if self.want_member_list:
                self.update_thread_member({
                    "guild_id": guild_id,
                    "user": presence["user"],
                    "status": ready["status"],
                    "custom_status": presence.get("custom_status"),
                })
            for guild_activities in self.subscribed_activities:
                if guild_activities["guild_id"] == guild_id:
                    selected_activities = guild_activities["members"]
                    break
            else:
                self.subscribed_activities.append({
                    "guild_id": guild_id,
                    "members": [],
                })
                selected_activities = self.subscribed_activities[-1]["members"]
            self.subscribed_activities_changed.append(guild_id)
        else:
            selected_activities = self.dm_activities
        for num, user in enumerate(selected_activities):
            if user["id"] == user_id:
                selected_activities[num] = ready
                break
        else:
            selected_activities.append(ready)
        self.dm_activities_changed = True


    def handle_channel_event(self, optext, new_channel):
        """Handle channel create, update and delete, for DMs and for guild channels"""
        channel_id = new_channel["id"]
        guild_id = new_channel.get("guild_id")
        if not guild_id:   # DMs
            if optext == "CHANNEL_DELETE":
                for num, dm in enumerate(self.dms):
                    if dm["id"] == channel_id:
                        self.dms.pop(num)
                        break
            else:
                self.add_dm(new_channel)
            self.dms_id = [dm["id"] for dm in self.dms]
            self.guilds_changed = True
            return

        for num, guild in enumerate(self.guilds):
            if guild["guild_id"] == guild_id:
                break
        else:
            return
        channels = self.guilds[num]["channels"]
        for num_ch, channel in enumerate(channels):
            if channel["id"] == channel_id:
                break
        else:
            num_ch = None

        if optext == "CHANNEL_DELETE":
            if num_ch is not None:
                channels.pop(num_ch)
        else:
            ready_data = self.convert_channel(new_channel)
            if num_ch is None:
                channels.append(ready_data)
            else:   # keep notification settings
                for key in ("message_notifications", "muted", "collapsed", "flags"):
                    if key in channels[num_ch]:
                        ready_data[key] = channels[num_ch][key]
                channels[num_ch] = ready_data
        self.guilds_changed = True


    def receiver(self):
        """Receive and handle all traffic from gateway, should be run in a thread"""
        logger.debug("Receiver started")
        self.resumable = False
        start_time = time.monotonic()
        while self.run and not self.wait:
            try:
                ws_opcode, data = self.ws.recv_data()
            except (
                ConnectionResetError,
                websocket._exceptions.WebSocketConnectionClosedException,
                OSError,
            ):
                self.resumable = True
                break
            if ws_opcode == 8 and len(data) >= 2:
                if not data:
                    self.resumable = True
                    break
                status = status_unpacker.unpack(data[0:2])[0]
                reason = data[2:].decode("utf-8", "replace")
                if status not in (1000, 1001):
                    logger.warning(f"Gateway status code: {status}, reason: {reason}")
                    if self.consecutive_errors >= 2:
                        self.disconnect_ws()
                        sys.exit(f"Failed to connect to gateway, error: {status} - {reason}")
                    self.consecutive_errors += 1
                self.resumable = status in (4000, 4009)
                break
            try:
                if data:
                    try:
                        response = json.loads(data)
                        opcode = response["op"]
                    except (ValueError, KeyError):
                        response = None
                        opcode = None
                    del data
                else:
                    response = None
                    opcode = None
            except Exception as e:
                logger.warning(f"Receiver error: {e}")
                self.resumable = True
                break

            now = int(time.monotonic())
            bucket_key = int(now) // 60
            if (bucket_key) > self.last_cleaned_bucket_evph:
                oldest_valid_bucket = (now - 3600) // 60
                stale_keys = [k for k in self.buckets_evph if k <= oldest_valid_bucket]
                for k in stale_keys:
                    del self.buckets_evph[k]
                self.last_cleaned_bucket_evph = bucket_key
            self.buckets_evph[bucket_key] = self.buckets_evph.get(bucket_key, 0) + 1

            logger.debug(f"Received: opcode={opcode}, optext={response["t"] if (response and "t" in response and response["t"]) else "None"}")
            # debug_events
            # if response.get("t"):
            #     debug.save_json(response, f"{int(time.time())}_{response["t"]}.json", False)

            # events sorted by frequency and importance
            if opcode == 0:
                self.sequence = int(response["s"])
                optext = response["t"]
                data = response["d"]
                self.execute_extensions_method_nochain("on_gateway_event", data, cache=True)

                if optext == "READY":
                    guild = None
                    ready_time_start = time.monotonic()
                    self.consecutive_errors = 0
                    self.session_id = data["session_id"]
                    self.clear_ready_vars()
                    time_log_string = "READY event time profile:\n"
                    if start_time:
                        time_log_string += f"    download - {round((ready_time_start - start_time) * 1000, 3)} ms\n"
                    last_messages = {}
                    # get my user data
                    self.set_my_user_data(data["user"])
                    self.my_id = data["user"]["id"]
                    self.premium = data["user"].get("premium_type") or 0
                    self.cache_users(data.get("users", []))
                    # guilds and channels
                    for guild in data["guilds"]:
                        self.add_guild(guild)
                        if not guild.get("unavailable"):
                            self.set_my_roles(guild)
                            # build list of last messages from each channel
                            for channel in guild["channels"]:
                                if channel["type"] not in (15, 16):   # skip forums
                                    last_messages[channel["id"]] = channel.get("last_message_id") or 0
                            # add threads to list of last messages from channels
                            for thread in guild.get("threads", []):
                                last_messages[thread["id"]] = thread.get("last_message_id") or 0
                    time_log_string += f"    guilds - {round((time.monotonic() - ready_time_start) * 1000, 3)} ms\n"
                    ready_time_mid = time.monotonic()
                    # DM channels
                    for dm in data["private_channels"]:
                        self.add_dm(dm, data)
                        last_messages[dm["id"]] = dm.get("last_message_id") or 0
                    self.dms = sorted(self.dms, key=lambda x: x["last_message_id"], reverse=True)
                    self.dms = sorted(self.dms, key=lambda x: x["last_message_id"] == 0)
                    for dm in self.dms:   # dont need it anymore
                        dm.pop("last_message_id")
                    self.dms_id = [dm["id"] for dm in self.dms]
                    time_log_string += f"    DMs - {round((time.monotonic() - ready_time_mid) * 1000, 3)} ms\n"
                    ready_time_mid = time.monotonic()
                    # unread messages and pings
                    for channel in data.get("read_states", []):
                        # last_message_id in read state is actually last_ACKED_message_id
                        channel_id = channel["id"]
                        if channel_id not in last_messages:
                            continue
                        last_message_id = last_messages[channel_id]
                        last_acked = channel.get("last_message_id") or 0
                        mention_count = channel.get("mention_count", 0)
                        unseen_channel = {
                            "last_message_id": last_message_id,
                            "last_acked_message_id": last_acked,   # dont allow it to be None
                            "mentions": ["True"] * mention_count if mention_count else [],   # message_id is unknown
                        }
                        if not last_message_id or int(last_acked) < int(last_message_id):
                            unseen_channel["last_acked_unreads_line"] = last_acked
                        self.read_state[channel_id] = unseen_channel
                    time_log_string += f"    read state ({len(self.read_state)} channels) - {round((time.monotonic() - ready_time_mid) * 1000, 3)} ms\n"
                    ready_time_mid = time.monotonic()
                    # guild and dm settings
                    for settings in data.get("user_guild_settings", []):
                        self.apply_guild_settings(settings)
                    self.process_hidden_channels()
                    self.guilds_changed = True
                    time_log_string += f"    channel settings - {round((time.monotonic() - ready_time_mid) * 1000, 3)} ms\n"
                    ready_time_mid = time.monotonic()
                    # blocked users
                    for relationship in data.get("relationships", []):
                        user_id = relationship["id"]
                        if relationship.get("type") == 2:
                            if user_id not in self.blocked:
                                self.blocked.append(user_id)
                        elif user_id in self.blocked:
                            self.blocked.remove(user_id)
                    time_log_string += f"    blocked users - {round((time.monotonic() - ready_time_mid) * 1000, 3)} ms\n"
                    ready_time_mid = time.monotonic()
                    # user settings
                    self.user_settings_proto = settings_to_proto(data.get("user_settings") or {})
                    self.proto_changed = True
                    time_log_string += f"    protobuf - {round((time.monotonic() - ready_time_mid) * 1000, 3)} ms\n"
                    ready_time_mid = time.monotonic()
                    # presences of friends and group dm members
                    for presence in data.get("presences", []):
                        self.add_presence(presence)
                    self.dm_activities_changed = True
                    # write debug data
                    if logger.getEffectiveLevel() == logging.DEBUG:
                        debug.save_json(debug.anonymize_guilds(self.guilds), "guilds.json")
                    time_log_string += f"    debug data - {round((time.monotonic() - ready_time_mid) * 1000, 3)} ms\n"
                    self.ready = True
                    time_log_string += f"    total - {round((time.monotonic() - ready_time_start) * 1000, 3)} ms"
                    logger.debug(time_log_string)
                    # READY is huge so lets save some memory
                    del (response, data, guild, last_messages)
                    data = None
                    gc.collect()

                elif optext == "MESSAGE_CREATE" and "content" in response["d"]:
                    now = int(time.monotonic())
                    bucket_key = int(now) // 60
                    if (bucket_key) > self.last_cleaned_bucket_msgph:
                        oldest_valid_bucket = (now - 3600) // 60
                        stale_keys = [k for k in self.buckets_msgph if k <= oldest_valid_bucket]
                        for k in stale_keys:
                            del self.buckets_msgph[k]
                        self.last_cleaned_bucket_msgph = bucket_key
                    self.buckets_msgph[bucket_key] = self.buckets_msgph.get(bucket_key, 0) + 1
                    message = response["d"]
                    if message.get("mention_here"):
                        message["mention_everyone"] = True
                    # saving roles to cache
                    if message["channel_id"] in self.subscribed_channels and "member" in message and "roles" in message["member"]:
                        self.add_member_roles(
                            message.get("guild_id"),
                            message["author"]["id"],
                            message["member"]["roles"],
                            nick=message["member"].get("nick"),
                            nonce=message["channel_id"],
                        )
                    if not is_relevant_message(optext, message, self.active_channel, self.channel_cache, self.guilds, self.my_id, self.my_roles) and not self.execute_extensions_method_first("on_message_event_is_irrelevant", message, optext, cache=True):
                        if message["author"]["id"] == self.my_id:   # dont process my messages from other clients
                            continue
                        self.messages_buffer.append({
                            "op": "MESSAGE_CREATE_QUICK",
                            "d": (message["content"], message["id"], message["channel_id"]),   # just to set channel as unread in tree
                        })
                        continue
                    message_done = prepare_message(message)
                    message_done.update({
                        "channel_id": message["channel_id"],
                        "guild_id": message.get("guild_id"),
                    })
                    if message_done["user_id"] == self.my_id:
                        message_done.update({
                            "nonce": message.get("nonce"),
                        })
                    self.messages_buffer.append({
                        "op": "MESSAGE_CREATE",
                        "d": message_done,
                    })

                elif optext == "MESSAGE_UPDATE":
                    message = response["d"]
                    if message.get("mention_here"):
                        message["mention_everyone"] = True
                    if not is_relevant_message(optext, message, self.active_channel, self.channel_cache, self.guilds, self.my_id, self.my_roles) and not self.execute_extensions_method_first("on_message_event_is_irrelevant", message, optext, cache=True):
                        continue
                    message_done = prepare_message(message)
                    message_done.update({
                        "channel_id": message["channel_id"],
                        "guild_id": message.get("guild_id"),
                    })
                    self.messages_buffer.append({
                        "op": "MESSAGE_UPDATE",
                        "d": message_done,
                    })

                elif optext == "MESSAGE_DELETE":
                    self.messages_buffer.append({
                        "op": "MESSAGE_DELETE",
                        "d": {
                            "id": data["id"],
                            "channel_id": data["channel_id"],
                            "guild_id": data.get("guild_id"),
                        },
                    })

                elif optext == "MESSAGE_DELETE_BULK":
                    for message_id in data["ids"]:
                        self.messages_buffer.append({
                            "op": "MESSAGE_DELETE",
                            "d": {
                                "id": message_id,
                                "channel_id": data["channel_id"],
                                "guild_id": data.get("guild_id"),
                            },
                        })

                elif optext == "MESSAGE_REACTION_ADD":
                    username, global_name, nick = self.get_user_names(data["user_id"], data.get("member"))
                    ready_data = {
                        "id": data["message_id"],
                        "channel_id": data["channel_id"],
                        "guild_id": data.get("guild_id"),
                        "emoji": data["emoji"]["name"],
                        "emoji_id": data["emoji"].get("id"),
                        "user_id": data["user_id"],
                        "username": username,
                        "global_name": global_name,
                        "nick": nick,
                    }
                    self.messages_buffer.append({
                        "op": "MESSAGE_REACTION_ADD",
                        "d": ready_data,
                    })

                elif optext == "MESSAGE_REACTION_ADD_MANY":
                    for reaction in data["reactions"]:
                        username, global_name, nick = self.get_user_names(reaction["user_id"], reaction.get("member"))
                        self.messages_buffer.append({
                            "op": "MESSAGE_REACTION_ADD",
                            "d": {
                                "id": data["message_id"],
                                "channel_id": data["channel_id"],
                                "guild_id": data.get("guild_id"),
                                "emoji": reaction["emoji"]["name"],
                                "emoji_id": reaction["emoji"].get("id"),
                                "user_id": reaction["user_id"],
                                "username": username,
                                "global_name": global_name,
                                "nick": nick,
                            },
                        })

                elif optext == "MESSAGE_REACTION_REMOVE":
                    ready_data = {
                        "id": data["message_id"],
                        "channel_id": data["channel_id"],
                        "guild_id": data.get("guild_id"),
                        "emoji": data["emoji"]["name"],
                        "emoji_id": data["emoji"].get("id"),
                        "user_id": data["user_id"],
                    }
                    self.messages_buffer.append({
                        "op": "MESSAGE_REACTION_REMOVE",
                        "d": ready_data,
                    })

                elif optext == "MESSAGE_ACK":
                    # received when other client ACKs messages
                    self.msg_ack_buffer.append({
                        "message_id": data["message_id"],
                        "channel_id": data["channel_id"],
                        "version": int(data.get("version", 0)),
                    })

                elif optext == "TYPING_START":
                    # received when user in currently subscribed guild channel starts typing
                    username, global_name, nick = self.get_user_names(data["user_id"], data.get("member"))
                    self.typing_buffer.append({
                        "user_id": data["user_id"],
                        "timestamp": data["timestamp"],
                        "channel_id": data["channel_id"],
                        "username": username,
                        "global_name": global_name,
                        "nick": nick,
                    })

                elif optext == "GUILD_MEMBERS_CHUNK":
                    if self.querying_members:   # received when requesting members (op 8)
                        self.querying_members = False
                        self.member_query_results = []
                        for member in data["members"]:
                            user_id = member["user"]["id"]
                            username = member["user"]["username"]
                            name = member.get("nick") or member["user"].get("global_name") or username
                            self.member_query_results.append({"id": user_id, "username": username, "name": name})
                            if username in self.mention_cache:
                                del self.mention_cache[username]
                            self.mention_cache[username] = user_id
                            if len(self.mention_cache) > LIMIT_MENTION_CACHE:
                                del self.mention_cache[next(iter(self.mention_cache))]
                    else:   # subscribed members changed presence and for updating thread member list
                        guild_id = data["guild_id"]
                        for member in data["members"]:
                            if "roles" not in member:
                                continue
                            self.add_member_roles(
                                guild_id,
                                member["user"]["id"],
                                member["roles"],
                                nick=member.get("nick"),
                            )
                            if data.get("nonce"):
                                self.roles_changed = data["nonce"]
                        for presence in data.get("presences", []):
                            presence["guild_id"] = guild_id
                            self.add_presence(presence)

                elif self.want_member_list and optext == "GUILD_MEMBER_LIST_UPDATE":
                    guild_id = data["guild_id"]
                    channel_id = data["id"]
                    list_id = channel_id
                    for guild in self.guilds:
                        if guild["guild_id"] == guild_id:
                            for channel in guild["channels"]:
                                if channel["id"] == channel_id:
                                    list_id = compute_member_list_id(channel.get("permission_overwrites", []))
                                    break
                            break
                    member_count = data.get("member_count", 0)
                    online_count = data.get("online_count", 0)
                    for guild_index, guild in enumerate(self.activities):
                        if guild[0] == guild_id:
                            guild[2] = member_count
                            guild[3] = online_count
                            break
                    else:
                        self.activities.append([guild_id, {}, member_count, online_count])   # [guild_id, member_lists]
                        guild_index = -1
                    counts = {g["id"]: g["count"] for g in data.get("groups", [])}
                    for operation in data["ops"]:
                        if operation["op"] != "SYNC" or operation["range"][0] != 0:   # keeping only first chunk (first 99)
                            continue
                        members_sync = []
                        for item in operation["items"]:
                            if "group" in item:
                                group_id = item["group"]["id"]
                                members_sync.append({"group": group_id, "count": counts.get(group_id, item["group"].get("count", 0))})
                            else:
                                member_data = item["member"]
                                presence = member_data.get("presence", {})
                                members_sync.append({
                                    "id": member_data["user"]["id"],
                                    "username": member_data["user"].get("username", "Unknown"),
                                    "global_name": member_data["user"].get("global_name"),
                                    "nick": member_data.get("nick"),
                                    "roles": member_data.get("roles", []),
                                    "status": presence.get("status", "offline"),
                                    "custom_status": presence.get("custom_status").get("text") if presence.get("custom_status") else None,
                                    "activities": [],   # missing in fluxer
                                })
                        self.activities[guild_index][1][list_id] = [0, members_sync]
                    self.activities_changed.append(guild_id)

                elif optext == "THREAD_MEMBER_LIST_UPDATE":
                    online = []
                    offline = []
                    for member in data["members"]:
                        member_data = member.get("member")
                        if not member_data or "username" not in member_data.get("user", {}):
                            continue
                        presence = member.get("presence") or {"status": "offline"}
                        target = offline if presence["status"] == "offline" else online
                        target.append({
                            "id": member_data["user"]["id"],
                            "username": member_data["user"]["username"],
                            "global_name": member_data["user"].get("global_name"),
                            "nick": member_data.get("nick"),
                            "roles": member_data.get("roles", []),
                            "status": presence.get("status", "offline"),
                            "custom_status": presence.get("custom_status").get("text") if presence.get("custom_status") else None,
                            "activities": [],   # missing in fluxer
                        })
                    grouped = []
                    if online:
                        online.sort(key=lambda x: x.get("global_name") or x["username"])
                        grouped.append({"group": "online", "count": len(online)})
                        grouped.extend(online)
                    if offline:
                        offline.sort(key=lambda x: x.get("global_name") or x["username"])
                        grouped.append({"group": "offline", "count": len(offline)})
                        grouped.extend(offline)
                    members = grouped
                    if len(members) > 100:
                        members = members[:99]
                    for guild_index, guild in enumerate(self.activities):
                        if guild[0] == data["guild_id"]:
                            break
                    else:
                        self.activities.append([data["guild_id"], {}, 0, 0])
                        guild_index = -1
                    self.activities[guild_index][1][data["thread_id"]] = [0, members]
                    self.activities_changed.append(data["guild_id"])

                elif optext == "PRESENCE_UPDATE":
                    # received when friend/DM user changes presence state (online/custom)
                    # or for updating subscribed thread member list
                    self.add_presence(data)

                elif optext == "PRESENCE_UPDATE_BULK":
                    for presence in data["presences"]:
                        presence["guild_id"] = data["guild_id"]
                        self.add_presence(presence)

                elif optext == "USER_UPDATE":
                    self.set_my_user_data(data)
                    self.my_id = data["id"]
                    self.premium = data.get("premium_type") or 0
                    self.user_update = (self.my_user_data, None)

                elif optext == "GUILD_MEMBER_UPDATE":
                    if data["user"]["id"] == self.my_id:
                        nick = data.get("nick")
                        changed_guild = None
                        for num, guild in enumerate(self.my_roles):
                            if guild["guild_id"] == data["guild_id"]:
                                self.my_roles[num]["roles"] = data["roles"]
                                self.my_roles[num]["nick"] = nick
                                changed_guild = data["guild_id"]
                                break
                        self.user_update = ({
                            "id": data["user"]["id"],
                            "nick": nick,
                        }, changed_guild)

                elif optext in ("THREAD_UPDATE", "THREAD_CREATE"):
                    self.threads_buffer.append({
                        "op": "THREAD_UPDATE",
                        "guild_id": data["guild_id"],
                        "threads": [self.convert_thread(data)],
                    })

                elif optext == "THREAD_LIST_SYNC":
                    threads = []
                    for thread in data["threads"]:
                        thread.setdefault("guild_id", data["guild_id"])
                        member = next((m for m in data.get("members", []) if m.get("id") == thread["id"]), None)
                        if member and "member" not in thread:
                            thread["member"] = member
                        threads.append(self.convert_thread(thread))
                    self.threads_buffer.append({
                        "op": "THREAD_UPDATE",
                        "guild_id": data["guild_id"],
                        "threads": threads,
                    })

                elif optext in ("THREAD_MEMBER_UPDATE", "THREAD_MEMBERS_UPDATE"):
                    # have to use thread from cache
                    cached = self.thread_cache.get(data.get("id"))
                    if not cached:
                        continue
                    guild_id, thread = cached
                    if optext == "THREAD_MEMBER_UPDATE":   # my membership
                        thread["joined"] = True
                        thread["muted"] = bool(data.get("muted"))
                        thread["message_notifications"] = self.get_thread_notifications({
                            "member": data,
                            "guild_id": guild_id,
                            "parent_id": thread["parent_id"],
                        })
                    elif self.my_id in [m.get("user_id") for m in data.get("added_members", [])]:
                        thread["joined"] = True
                    elif self.my_id in data.get("removed_member_ids", []):
                        thread["joined"] = False
                    else:
                        continue
                    self.threads_buffer.append({
                        "op": "THREAD_UPDATE",
                        "guild_id": guild_id or data.get("guild_id"),
                        "threads": [thread],
                    })

                elif optext == "THREAD_DELETE":
                    self.thread_cache.pop(data["id"], None)
                    self.threads_buffer.append({
                        "op": "THREAD_DELETE",
                        "guild_id": data["guild_id"],
                        "threads": [{
                            "id": data["id"],
                            "parent_id": data["parent_id"],
                        }],
                    })

                elif optext == "USER_SETTINGS_UPDATE":
                    self.user_settings_proto = settings_to_proto(data)
                    self.proto_changed = True

                elif optext == "USER_GUILD_SETTINGS_UPDATE":
                    self.apply_guild_settings(data)

                elif optext in ("RELATIONSHIP_ADD", "RELATIONSHIP_UPDATE", "RELATIONSHIP_REMOVE"):
                    if optext == "RELATIONSHIP_REMOVE":
                        data["type"] = 0
                    user_id = data["id"]
                    if data.get("type") == 2:
                        if user_id not in self.blocked:
                            self.blocked.append(user_id)
                    elif user_id in self.blocked:
                        self.blocked.remove(user_id)

                elif optext == "PASSIVE_UPDATES":
                    # channel unread states
                    for channel_id, last_message_id in data.get("channels", {}).items():
                        if channel_id in self.read_state:
                            self.read_state[channel_id]["last_message_id"] = last_message_id   # this is ref in app.py
                    # changed voice states
                    for state in data.get("voice_states", []):
                        state.setdefault("guild_id", data["guild_id"])
                        self.update_voice_channel_state(state)

                elif optext == "VOICE_STATE_UPDATE":
                    # only voice channel presence, calls are not implemented yet
                    if data.get("guild_id"):
                        self.update_voice_channel_state(data)

                elif optext in ("CHANNEL_CREATE", "CHANNEL_UPDATE", "CHANNEL_DELETE"):
                    self.handle_channel_event(optext, response["d"])

                elif optext == "CHANNEL_UPDATE_BULK":
                    for channel in data["channels"]:
                        channel.setdefault("guild_id", data["guild_id"])
                        self.handle_channel_event("CHANNEL_UPDATE", channel)

                elif optext in ("CHANNEL_RECIPIENT_ADD", "CHANNEL_RECIPIENT_REMOVE"):
                    for dm in self.dms:
                        if dm["id"] == data["channel_id"]:
                            user_id = data["user"]["id"]
                            dm["recipients"] = [x for x in dm["recipients"] if x["id"] != user_id]
                            if optext == "CHANNEL_RECIPIENT_ADD":
                                dm["recipients"].insert(0, {
                                    "id": user_id,
                                    "username": data["user"].get("username", "Unknown"),
                                    "global_name": data["user"].get("global_name"),
                                })
                            self.guilds_changed = True
                            break

                elif optext in ("GUILD_CREATE", "GUILD_SYNC", "GUILD_UPDATE", "GUILD_DELETE"):
                    if optext in ("GUILD_CREATE", "GUILD_SYNC"):
                        if data.get("unavailable"):
                            continue
                        guild_id = data["id"]
                        self.cache_users(data.get("users", []))
                        self.remove_guild(guild_id)
                        self.add_guild(data)
                        self.set_my_roles(data)
                        settings = USER_GUILD_SETTINGS.get(str(guild_id))
                        if settings:
                            self.apply_guild_settings(settings)
                        self.guilds_changed = True
                    elif optext == "GUILD_UPDATE":
                        guild_id = data.get("id") or data.get("guild_id")
                        for num, guild in enumerate(self.guilds):
                            if guild["guild_id"] == guild_id:
                                self.guilds[num]["owned"] = self.my_id == data.get("owner_id")
                                self.guilds[num]["name"] = data.get("name", guild["name"])
                                self.guilds[num]["description"] = data.get("description")
                                self.guilds[num]["premium"] = data.get("premium_tier", 0)
                                self.guilds_changed = True
                                break
                    elif optext == "GUILD_DELETE":
                        if data.get("unavailable"):   # keep it until guild create arrives
                            continue
                        for guild in self.guilds:
                            if guild["guild_id"] == data["id"]:
                                self.remove_guild(data["id"])
                                self.guilds_changed = True
                            break

                elif optext in ("GUILD_ROLE_CREATE", "GUILD_ROLE_UPDATE", "GUILD_ROLE_UPDATE_BULK", "GUILD_ROLE_DELETE"):
                    guild_id = data["guild_id"]
                    for num_guild, guild in enumerate(self.roles):
                        if guild["guild_id"] == guild_id:
                            break
                    else:
                        continue
                    guild_roles = self.roles[num_guild]["roles"]
                    changed_role_id = None
                    if optext == "GUILD_ROLE_DELETE":
                        guild_roles[:] = [x for x in guild_roles if x["id"] != data["role_id"]]
                        changed_role_id = data["role_id"]
                    else:
                        for role in data["roles"] if optext == "GUILD_ROLE_UPDATE_BULK" else [data["role"]]:
                            new_role = {
                                "id": role["id"],
                                "name": role.get("name", "Unknown"),
                                "color": role.get("color", 0),
                                "position": role.get("position", 0),   # for sorting
                                "hoist": role.get("hoist", False),   # separated from online members
                                "permissions": role.get("permissions", "0"),
                            }
                            for num, role_old in enumerate(guild_roles):
                                if role_old["id"] == role["id"]:
                                    guild_roles[num] = new_role
                                    break
                            else:
                                guild_roles.append(new_role)
                            changed_role_id = role["id"]
                            # update default role
                            if role["id"] == guild_id:
                                for guild_g in self.guilds:
                                    if guild_g["guild_id"] == guild_id:
                                        guild_g["base_permissions"] = role.get("permissions", 0)
                                        break
                    self.roles[num_guild]["roles"] = sorted(self.roles[num_guild]["roles"], key=lambda x: x.get("position", 0), reverse=True)
                    self.roles[num_guild]["roles"] = sorted(self.roles[num_guild]["roles"], key=lambda x: not bool(x.get("color")))
                    if not self.user_update:
                        self.user_update = (None, None)
                    self.guild_roles_changed = (guild_id, changed_role_id)

                elif optext == "GUILD_EMOJIS_UPDATE":
                    for guild_emojis in self.emojis:
                        if guild_emojis["guild_id"] == data["guild_id"]:
                            new_guild_emojis = []
                            for emoji in data["emojis"]:
                                if not emoji.get("available", True):
                                    continue
                                if emoji.get("animated"):
                                    new_guild_emojis.append((emoji["id"], emoji["name"], True))
                                else:
                                    new_guild_emojis.append((emoji["id"], emoji["name"]))
                            guild_emojis["emojis"] = new_guild_emojis
                            break

                elif optext == "GUILD_STICKERS_UPDATE":
                    for guild_stickers in self.stickers:
                        if guild_stickers["pack_id"] == data["guild_id"]:
                            stickers = []
                            for sticker in data["stickers"]:
                                 if sticker.get("available", True):
                                     stickers.append({"id": sticker["id"], "name": sticker["name"]})
                            guild_stickers["stickers"] = stickers
                            break

                elif optext == "SESSIONS_REPLACE":
                    # received when new client is connected
                    self.my_status = {"activities": []}
                    self.status_changed = True

            elif opcode == 1:
                self.send({"op": 1, "d": self.sequence})

            elif opcode == 7:
                logger.info("Host requested reconnect")
                self.resumable = True
                break

            elif opcode == 9:
                if not self.ready:
                    logger.error("Failed initializing a session: There is probably a server-side error")
                    self.state = 3
                    break
                logger.info("Session invalidated, reconnecting")
                break   # fluxer doesnt allow resuming after this

            elif opcode == 10:
                self.heartbeat_interval = int(response["d"]["heartbeat_interval"])

            elif opcode == 11:
                self.heartbeat_received = True
                self.gateway_ping_time = round(time.monotonic() - self.heartbeat_sent_time, 3)

            elif opcode == 12:
                logger.warning(f"Gateway error: {response["d"].get("code")} - {response["d"].get("message")}")

        self.state = 0
        logger.debug("Receiver stopped")
        self.reconnect_requested = True
        self.heartbeat_running = False


    def send_heartbeat(self):
        """Send heartbeat to gateway, if response is not received triggers reconnect, should be run in a thread"""
        logger.debug(f"Heartbeater started, interval={self.heartbeat_interval/1000} s")
        self.heartbeat_running = True
        self.heartbeat_received = True
        # wait for ready event for some time
        sleep_time = 0
        while not self.ready:
            if sleep_time >= self.heartbeat_interval / 100:
                sys.exit("Ready event could not be processed in time, probably because of too many servers. Exiting...")
            time.sleep(0.5)
            sleep_time += 5
        heartbeat_interval_rand = int(self.heartbeat_interval * (0.8 - 0.6 * random.random()) / 1000)
        self.heartbeat_sent_time = int(time.monotonic())
        while self.run and not self.wait and self.heartbeat_running:
            if time.monotonic() - self.heartbeat_sent_time >= heartbeat_interval_rand:
                self.send({"op": 1, "d": self.sequence})
                self.heartbeat_sent_time = int(time.monotonic())
                logger.debug("Sent heartbeat")
                if not self.heartbeat_received:
                    logger.warning("Heartbeat reply not received")
                    self.resumable = True
                    break
                self.heartbeat_received = False
                heartbeat_interval_rand = int(self.heartbeat_interval * (0.8 - 0.6 * random.random()) / 1000)
            # sleep(heartbeat_interval * jitter), but jitter is limited to (0.1 - 0.9)
            # in this time heartbeat ack should be received from fluxer
            time.sleep(1)
        self.state = 0
        logger.debug("Heartbeater stopped")
        self.reconnect_requested = True


    def authenticate(self):
        """Authenticate client with fluxer gateway, token is sent without prefix"""
        properties = self.client_prop if isinstance(self.client_prop, dict) else {}
        payload = {
            "op": 2,
            "d": {
                "token": self.token.removeprefix("Bot "),
                "properties": {
                    "os": str(properties.get("os", sys.platform)),
                    "browser": "donacord",
                    "device": "donacord",
                },
                "presence": {
                    "status": "online",
                    "afk": False,
                    "mobile": False,
                },
                "flags": self.capabilities if self.capabilities is not None else DEFAULT_CAPABILITIES,
            },
        }
        if self.bot:
            payload["d"]["flags"] = 0   # bots always get threads
        self.send(payload)


    def resume(self):
        """
        Try to resume fluxer gateway session on a new socket.
        Return True if resume was sent, 9 means resuming has failed
        """
        if not self.ws:
            return 9
        self.ws.close(status=4000, timeout=0)   # this will stop receiver
        time.sleep(1)   # so receiver ends before opening new socket
        self.ws = websocket.WebSocket()
        error = self.connect_ws(resume=True)
        if error:
            logger.info("Failed to resume connection")
            return 9
        try:
            self.ws.recv()   # hello
        except (websocket._exceptions.WebSocketException, OSError):
            return 9
        self.send({"op": 6, "d": {"token": self.token.removeprefix("Bot "), "session_id": self.session_id, "seq": self.sequence}})
        logger.debug("Resume sent")
        return True


    def reconnect(self):
        """Try to resume session, if cant, create new one"""
        if not self.wait:
            self.state = 2
            logger.info("Trying to reconnect")
        try:
            code = None
            if self.resumable:
                self.resumable = False
                code = self.resume()
            if code == 9 or code is None:
                logger.debug("Restarting connection")
                if self.ws:
                    self.ws.close(timeout=0)   # this will stop receiver
                    time.sleep(1)   # so receiver ends before opening new socket
                self.ready = False   # will receive new ready event
                self.ws = websocket.WebSocket()
                error = self.connect_ws()
                if error:
                    logger.debug("No internet connection")
                    self.ws.close()
                    if not self.wait:
                        threading.Thread(target=self.wait_online, daemon=True, args=()).start()
                    return
                self.authenticate()
            self.wait = False
            # restarting threads
            if not self.receiver_thread.is_alive():
                self.receiver_thread = threading.Thread(target=self.receiver, daemon=True)
                self.receiver_thread.start()
            if not self.heartbeat_thread.is_alive():
                self.heartbeat_thread = threading.Thread(target=self.send_heartbeat, daemon=True)
                self.heartbeat_thread.start()
            self.state = 1
            logger.debug("Connection established")
        except (socket.gaierror, TimeoutError, ConnectionResetError):
            if not self.wait:   # if not running from wait_online
                logger.warning("No internet connection")
                self.ws.close()
                threading.Thread(target=self.wait_online, daemon=True, args=()).start()


    def wait_online(self):
        """Wait for network, try to reconnect every 5s"""
        self.wait = True
        while self.run and self.wait:
            self.reconnect_requested = True
            time.sleep(5)


    def get_state(self):
        """
        Return current state of gateway:
        0 - gateway is disconnected
        1 - gateway is connected
        2 - gateway is reconnecting
        """
        return self.state


    def update_presence(self, status, custom_status=None, custom_status_emoji=None, activities=None, afk=False):   # noqa
        """Update client status. Statuses: online, idle, dnd, invisible, offline. Activities are missing in fluxer and ignored"""
        payload = {
            "op": 3,
            "d": {
                "status": status,
                "afk": bool(afk),
                "mobile": False,
            },
        }
        if custom_status or custom_status_emoji:
            custom = {}
            if custom_status:
                custom["text"] = custom_status
            if custom_status_emoji:
                if custom_status_emoji.get("id"):
                    custom["emoji_id"] = custom_status_emoji["id"]
                else:
                    custom["emoji_name"] = custom_status_emoji.get("name")
            payload["d"]["custom_status"] = custom
        else:
            payload["d"]["custom_status"] = None   # clear it
        self.send(payload)
        logger.debug("Updated presence")


    def subscribe(self, channel_id, guild_id, thread=False):
        """
        Subscribe to the channel to receive typing events, member list and threads for its guild.
        This channel is considered to be active channel.
        Fluxer has one member list per guild, so only the newest channel keeps member list, DMs need no subscription.
        """
        self.active_channel = channel_id
        if self.bot or not guild_id:
            return
        for num, guild in enumerate(self.subscribed):
            if guild["guild_id"] == guild_id:
                break
        else:
            self.subscribed.append({
                "guild_id": guild_id,
                "channels": [],
                "threads": [],
                "members": [],
            })
            num = -1
        guild = self.subscribed[num]
        subscription = {
            "active": True,
            "typing": True,
            "threads": True,
        }
        if thread:
            if channel_id not in guild["threads"]:
                guild["threads"].append(channel_id)
                if len(guild["threads"]) > LIMIT_SUBSCRIBED_THREADS:
                    removed_id = guild["threads"].pop(0)
                    for guild_index, guild_rem in enumerate(self.activities):
                        if guild_rem[0] == guild_id:
                            self.activities[guild_index][1].pop(removed_id, None)
                            break
            subscription["thread_member_lists"] = guild["threads"]
        else:
            if guild["channels"][:1] != [channel_id]:   # only one member list per guild
                for guild_activities in self.activities:
                    if guild_activities[0] == guild_id:
                        for list_id in list(guild_activities[1]):
                            if list_id not in guild["threads"]:
                                del guild_activities[1][list_id]
                        break
            guild["channels"] = [channel_id]
            if self.want_member_list:
                subscription["member_list_channels"] = {channel_id: MEMBER_LIST_RANGE}
        self.send({
            "op": 14,
            "d": {
                "subscriptions": {
                    guild_id: subscription,
                },
            },
        })


    def subscribe_member(self, member_id, guild_id):
        """Subscribe to the member account to receive presence updates from gateway, fluxer allows 1000 members"""
        for num, guild in enumerate(self.subscribed):
            if guild["guild_id"] == guild_id:
                if member_id in guild["members"]:
                    logger.debug("Already subscribed to the member")
                else:
                    logger.debug("Adding member to subscribed")
                    guild["members"].append(member_id)
                    self.send({
                        "op": 14,
                        "d": {
                            "subscriptions": {
                                guild_id: {
                                    "members": guild["members"][-1000:],
                                },
                            },
                        },
                    })
                break


    def request_members(self, guild_id, members, query=None, limit=None, nonce=None, force_query=False):
        """Request update chunk for specified members in this guild.
        GUILD_MEMBERS_CHUNK event will be received after this.
        """
        if query or force_query:
            self.querying_members = True
        if members or query:
            payload = {
                "op": 8,
                "d": {
                    "guild_id": guild_id,
                    "presences": False,
                },
            }
            if members:
                payload["d"]["user_ids"] = members[:100]
                if nonce:
                    payload["d"]["nonce"] = nonce
            else:
                payload["d"]["query"] = query
                payload["d"]["limit"] = min(limit or 25, 100)
            self.send(payload)
            logger.debug("Requesting guild members chunk")


    def request_voice_gateway(self, guild_id, channel_id, mute, video, preferred_regions):   # noqa
        """Request voice gateway, calls are not implemented yet"""
        logger.warning("Calls are not implemented yet")


    def request_voice_disconnect(self):
        """Request disconnect from voice gateway and leave call, calls are not implemented yet"""
        self.voice_gateway_data_ready = 0


    def update_voice_state(self, guild_id, channel_id, mute, video, preferred_regions):   # noqa
        """Update this client mute state while in voice call, calls are not implemented yet"""
        pass


    def set_subscribed_channels(self, subscribed_channels):
        """Set currently subscribed channels so MESSAGE_ events can be faster processed for other channels"""
        self.subscribed_channels = subscribed_channels


    def set_channel_cache(self, channel_cache):
        """Set local channel_cache"""
        self.channel_cache = channel_cache


    def set_want_member_list(self, want):
        """Set if client wants to receive member list updates"""
        self.want_member_list = want


    def set_want_summaries(self, want):
        """Set if client wants to receive summaries, missing in fluxer"""
        self.want_summaries = want


    def set_offline(self):
        """Set offline client status"""
        # this will trigger reconnect from thread guard
        self.reconnect_requested = True


    def clear_mention_cache(self):
        """Clear mention cache"""
        self.mention_cache = {}


    def get_ready(self):
        """Return whether gateway processed entire READY event"""
        return self.ready


    def get_read_state(self):
        """Get all channels read state after connecting, channels are in a dict keyed with their id for more efficient lookup"""
        return self.read_state


    def get_dms(self):
        """
        Get list of open DMs with their recipient
        DM types:
        1 - single person DM
        3 - group DM (name is not None)
        """
        return self.dms, self.dms_id, self.dm_nicks


    def get_guilds(self):
        """
        Get list of guilds and channels with their metadata, updated only when reconnecting or guild/channels changed
        Channel types:
        0 - text
        2 - voice
        4 - category
        5 - announcements
        11/12 - thread
        15 - forum (contains only threads)
        16 - media
        998 - link
        message_notifications:
        0 - all messages
        1 - only mentions
        2 - nothing
        """
        if self.guilds_changed:
            self.guilds_changed = False
            return self.guilds
        return None


    def get_should_redraw_tree(self):
        """Get what guild causes tree redraw"""
        if self.should_redraw_tree:
            cache = self.should_redraw_tree
            self.should_redraw_tree = None
            return cache
        return None


    def get_roles(self):
        """Get list of roles for all guilds with their metadata, updated only when reconnecting"""
        return self.roles


    def get_blocked(self):
        """Get list of blocked user ids"""
        return self.blocked


    def get_settings_proto(self):
        """Get account settings, only proto 1, translated from fluxer user settings"""
        if self.proto_changed:
            self.proto_changed = False
            return self.user_settings_proto
        return None


    def get_premium(self):
        """Get premium state of my account"""
        return self.premium


    def get_my_roles(self):
        """Get list of my roles for all servers"""
        return self.my_roles


    def get_my_id(self):
        """Get my fluxer user ID"""
        return self.my_id


    def get_my_user_data(self):
        """Get my user data"""
        return self.my_user_data


    def get_my_status(self):
        """Get my activity status, fluxer has no rich presence so activities are empty"""
        if self.status_changed:
            self.status_changed = False
            return self.my_status
        return None


    def get_dm_activities(self):
        """Get list of friends with their status and custom status, updated regularly"""
        if self.dm_activities_changed:
            self.dm_activities_changed = False
            return self.dm_activities
        return None


    def get_activities(self):
        """Get member activities, updated regularly"""
        if self.activities_changed:
            cache = self.activities_changed
            self.activities_changed = []
            return self.activities, cache
        return [], []


    def get_subscribed_activities(self):
        """Get subscribed member activities, updated regularly"""
        if self.subscribed_activities_changed:
            cache = self.subscribed_activities_changed
            self.subscribed_activities_changed = []
            return self.subscribed_activities, cache
        return [], []


    def get_member_roles(self):
        """Get member roles, updated regularly"""
        if self.roles_changed:
            temp = self.roles_changed
            self.roles_changed = False
            return self.member_roles, temp
        return None, None


    def get_app_command_autocomplete_resp(self):
        """Get app command autocomplete response, fluxer has no app commands"""
        return []


    def get_emojis(self):
        """Get all guilds emojis"""
        return self.emojis


    def get_stickers(self):
        """Get all guilds stickers"""
        return self.stickers


    def get_member_query_results(self):
        """Get member query results, updated after request_members() with query is called"""
        if self.member_query_results:
            cache = self.member_query_results
            self.member_query_results = []
            return cache
        return None


    def get_voice_gateway(self):
        """Get voice gateway data when it is ready, calls are not implemented yet"""
        return


    def get_token_update(self):
        """Get new refreshed token"""
        cache = self.token_update
        self.token_update = None
        return cache


    def get_user_update(self):
        """
        Get a tuple of:
        user update (self) - dict,
        whether roles have changed - guild_id
        whether guild roles have changed - (guild_id, role_id)
        If user_update has only user_id and nick, then its guild_member_update event.
        """
        if self.user_update:
            cache = (*self.user_update, self.guild_roles_changed)
            self.user_update = None
            self.guild_roles_changed = None
            return cache
        return None


    def get_voice_states(self):
        """Get voice states"""
        return self.voice_states


    def get_stats(self):
        """Get gateway stats"""
        def get_bucket_per_hour(self, attribute):
            now = time.monotonic()
            oldest_valid_bucket = (int(now) - 3600) // 60
            stale_keys = [k for k in attribute if k <= oldest_valid_bucket]
            for k in stale_keys:   # clean up stale buckets
                del attribute[k]
            raw_count = sum(attribute.values())
            elapsed = now - self.start_time
            if elapsed >= 3600:
                return raw_count
            # extrapolate
            effective_elapsed = max(elapsed, 10)   # prevent spikes
            extrapolated_rate = (raw_count / effective_elapsed) * 3600   # scale
            return round(extrapolated_rate)

        members_count = 0
        for guild in self.member_roles:
            members_count += len(guild["members"])
        return (
            get_bucket_per_hour(self, self.buckets_evph),
            get_bucket_per_hour(self, self.buckets_msgph),
            self.gateway_ping_time,
            len(self.messages_buffer),
            members_count,
        )


    def get_messages(self):
        """
        Get message CREATE, UPDATE, DELETE and ACK events for every guild and channel.
        Returns 1 by 1 event as an update for list of messages.
        """
        if len(self.messages_buffer) == 0:
            return None
        return self.messages_buffer.pop(0)


    def get_typing(self):
        """
        Get typing across guilds.
        Returns 1 by 1 event as an update for list of typing.
        """
        if len(self.typing_buffer) == 0:
            return None
        return self.typing_buffer.pop(0)


    def get_summaries(self):
        """
        Get summaries, missing in fluxer.
        Returns 1 by 1 event as an update for list of summaries.
        """
        return


    def get_message_ack(self):
        """
        Get messages seen by other clients.
        Returns 1 by 1 ack event.
        """
        if len(self.msg_ack_buffer) == 0:
            return None
        return self.msg_ack_buffer.pop(0)


    def get_threads(self):
        """
        Get thread update related events: update, crate and delete.
        Returns 1 by 1 update event with opcode.
        """
        if len(self.threads_buffer) == 0:
            return None
        return self.threads_buffer.pop(0)


    def get_call_events(self):
        """
        Get call events, calls are not implemented yet.
        Returns 1 by 1 call event.
        """
        if len(self.call_buffer) == 0:
            return None
        return self.call_buffer.pop(0)


    # BOT STUFF
    def bot_get_interactions(self):
        """Get raw interaction events, missing in fluxer. FOR BOTS ONLY"""
        return
