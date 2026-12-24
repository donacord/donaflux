import os
import re
from datetime import datetime

PLATFORM_TYPES = ("Desktop", "Xbox", "Playstation", "IOS", "Android", "Nitendo", "Linux", "MacOS")   # unused, kept for compatibility
CONTENT_TYPES = ("Played Game", "Watched Media", "Top Game", "Listened Media", "Listened Session", "Top Artist", "Custom Status", "Launched Activity", "Leaderboard")   # unused, kept for compatibility
GIF_PROVIDERS = ("tenor.com/", "giphy.com/", "klipy.com/")
YOUTUBE_DOMAINS = ("youtube.", "youtu.be")
DEFAULT_MEDIA_HOST = "fluxerusercontent.com"

match_url = re.compile(r"https?:\/\/[\w-]+(?:\.[\w-])+[^\s)\]>]*")

# changed with set_media_host from fluxer_discord
media_host = DEFAULT_MEDIA_HOST
FLUXER_CDN_ATTACHMENTS = (f"https://{DEFAULT_MEDIA_HOST}/attachments/",)
match_fluxer_attachment_url = re.compile(rf"https?:\/\/{re.escape(DEFAULT_MEDIA_HOST)}\/attachments\/\d+\/\d+\/([^\?\s)\]>]+)(?:\?.+)?")
match_fluxer_fake_emoji = re.compile(rf"\[([^\[\]]*)\]\((https?:\/\/{re.escape(DEFAULT_MEDIA_HOST)}\/emojis\/(\d+)(?:\.(\w+))?(?:\?[^\s)]*)?)\)")


def set_media_host(host):
    """Set fluxer media host, used for detecting attachment urls in message content"""
    global media_host, FLUXER_CDN_ATTACHMENTS, match_fluxer_attachment_url, match_fluxer_fake_emoji
    media_host = host
    FLUXER_CDN_ATTACHMENTS = (f"https://{host}/attachments/", f"http://{host}/attachments/")
    match_fluxer_attachment_url = re.compile(rf"https?:\/\/{re.escape(host)}\/attachments\/\d+\/\d+\/([^\?\s)\]>]+)(?:\?.+)?")
    match_fluxer_fake_emoji = re.compile(rf"\[([^\[\]]*)\]\((https?:\/\/{re.escape(host)}\/emojis\/(\d+)(?:\.(\w+))?(?:\?[^\s)]*)?)\)")


def generate_timestamp(timestamp, timestamp_format, unix=False):
    """Convert timestamp string to discord timestamp notation"""
    try:
        time_obj = datetime.strptime(timestamp, "%Y-%m-%dT%H:%M:%S.%f%z")
    except ValueError:
        time_obj = datetime.strptime(timestamp, "%Y-%m-%dT%H:%M:%S%z")   # edge case
    if unix:
        return int(time_obj.timestamp())
    return f"<t:{int(time_obj.timestamp())}:{timestamp_format}>"


def quote(text):
    """Prefix '> ' to text and to each newline"""
    return f"> {text.replace("\n", "\n> ")}"


def convert_stickers(stickers):
    """Convert fluxer sticker items {id, name, animated} to {id, name, format_type}"""
    return [{
        "id": sticker["id"],
        "name": sticker.get("name", "Unknown"),
        "format_type": 4 if sticker.get("animated") else 1,
    } for sticker in stickers or []]


def convert_attachments(attachments):
    """Convert fluxer attachments to embed-like items"""
    converted = []
    for attachment in attachments or []:
        name = attachment.get("filename", "Unknown")
        if attachment.get("title"):
            name = attachment["title"] + os.path.splitext(name)[1]
        if attachment.get("flags", 0) & (1 << 3) and not name.startswith("SPOILER_"):
            name = "SPOILER_" + name
        url = attachment.get("url") or attachment.get("proxy_url")
        if attachment.get("expired") or not url:
            name += " (expired)"
            url = ""
        data = {
            "type": attachment.get("content_type", "unknown"),
            "name": name,
            "url": url,
            "proxy_url": attachment.get("proxy_url"),
            "hw": (attachment["height"], attachment.get("width")) if "height" in attachment else None,
        }
        if attachment.get("duration"):
            data["duration"] = round(attachment["duration"])
        converted.append(data)
    return converted


def replace_fake_emojis(content, embeds):
    """Convert fake emoji links into fluxer emojis and remove their embeds"""
    if not content or "/emojis/" not in content:
        return content, embeds
    urls = set()

    def convert(match):
        label, url, emoji_id, extension = match.groups()
        urls.add(url)
        name = re.sub(r"\W", "", label)
        if len(name) < 2:
            name = "unknown"
        animated = "a" if extension == "gif" or "animated=true" in url else ""
        return f"<{animated}:{name}:{emoji_id}>"

    content = match_fluxer_fake_emoji.sub(convert, content)
    embeds = [embed for embed in embeds or [] if embed.get("url") not in urls]
    return content, embeds


def prepare_embeds(embeds, message_content):
    """Prepare message embeds, link preview children are flattened"""
    ready_embeds = []
    for embed in embeds or []:
        content = []
        main_url = None
        proxy_url = None
        hw = None
        skip_main_url = False
        media = []
        embed_type = embed.get("type", "unknown")
        url = embed.get("url", "")
        title = embed.get("title")
        video_url = embed.get("video", {}).get("url", "")
        is_gif = any(domain in url for domain in GIF_PROVIDERS)
        is_yt = any(domain in url + video_url for domain in YOUTUBE_DOMAINS)

        if url and not is_gif:
            normalized_content = message_content.replace("https://x.com", "https://twitter.com")
            normalized_url = url.rstrip("/")
            matches = re.findall(match_url, normalized_content)
            matching_url = next((match for match in matches if match.rstrip("/") == normalized_url), None)
            already_shown = matching_url is not None
            if already_shown and embed_type == "rich":
                message_content = re.sub(re.escape(matching_url), "", message_content, count=1)
                already_shown = False
            if embed_type == "image" or (embed_type != "rich" and media_host not in url) or not already_shown:
                main_url = url
                skip_main_url = True

        author_name = embed.get("author", {}).get("name")
        if author_name and not is_gif:
            provider = embed.get("provider", {}).get("name")
            on_provider = f" on {provider}" if provider and embed_type == "video" else ""
            author = quote(f"*— By: {author_name}{on_provider}*")
        else:
            author = None

        if title:
            if main_url:
                content = [f"[{title}]({main_url})"]
            else:
                content.append(quote(title))
        # skip long descriptions for yt
        if embed.get("description") and not is_yt:
            content.append(quote(embed["description"]))

        # check for all urls in content so far and set to media = false
        for line in content:
            media += [False] * len(re.findall(match_url, line))

        for field in embed.get("fields", []):
            content.append(quote(field["name"]))
            content.append(quote(field["value"]))
            media += [False] * len(re.findall(match_url, field["name"] + "\n" + field["value"]))

        thumbnail = embed.get("thumbnail")
        if thumbnail:
            proxy_url = thumbnail.get("proxy_url")
            hw = (thumbnail.get("height"), thumbnail.get("width"))

        for key in ("image", "video", "audio"):
            media_url = embed.get(key, {}).get("url")
            if not media_url:
                continue
            # yt url is just embed player link, dont show it
            if not (key == "video" and is_yt) and not any(media_url in line for line in content):
                if embed_type == "rich":
                    content.append(quote(media_url))
                elif embed_type.startswith("gif") and title:
                    content = [f"[{title}]({media_url})"]
                    media = []
                else:
                    content.append(media_url)
                # only urls that are in content get a media flag
                media.append(True)
            if key == "image" or not skip_main_url:
                main_url = media_url
            if not proxy_url and "proxy_url" in embed[key]:
                proxy_url = embed[key]["proxy_url"]
                hw = (embed[key].get("height"), embed[key].get("width"))

        footer_text = embed.get("footer", {}).get("text")
        if footer_text:
            content.append(quote(footer_text))
            media += [False] * len(re.findall(match_url, footer_text))

        if author and content and (embed_type in ("video", "rich") or content[-1].startswith("> ")):
            content.append(author)
        content = "\n".join(content)
        if content or proxy_url:
            if proxy_url and not content:
                content = " "
            if content == message_content:
                message_content = ""
            if (
                message_content.startswith("https://")
                and " " not in message_content and "\n" not in message_content
                and ((main_url and main_url in message_content) or any(domain in content for domain in GIF_PROVIDERS))
            ):
                message_content = ""
            ready_data = {
                "type": embed_type,
                "name": None,
                "url": content,
                "main_url": main_url,
                "proxy_url": proxy_url,
                "hw": hw,
            }
            if embed_type == "rich":
                ready_data["media"] = media
            ready_embeds.append(ready_data)

        # fluxer link previews can have one nested embed
        for child in embed.get("children", []):
            child_embeds, message_content = prepare_embeds([child], message_content)
            ready_embeds.extend(child_embeds)

    return ready_embeds, message_content


def content_to_attachment(message, embeds):
    """Convert attachment url in message content into real attachment"""
    content = message["content"]
    if any(x in content for x in FLUXER_CDN_ATTACHMENTS):
        matches = []

        def collect(m):
            matches.append((m.group(0), m.group(1)))
            return ""

        message["content"] = match_fluxer_attachment_url.sub(collect, content)
        for attachment in matches:
            for embed in embeds:
                if embed["url"].split("?")[0] == attachment[0].split("?")[0]:   # query url part usually changes
                    break
            else:
                embeds.append({
                    "type": "unknown",
                    "url": attachment[0],
                    "name": attachment[1],
                })
    return message, embeds


def prepare_message(message):
    """Prepare message dict"""
    # replied message
    if "referenced_message" in message:
        ref = message["referenced_message"]
        if ref:
            ref_mentions = []
            for mention in ref.get("mentions", []):
                if isinstance(mention, str):
                    mention = {"id": mention}   # noqa
                ref_mentions.append({
                    "username": mention.get("username"),
                    "global_name": mention.get("global_name"),
                    "id": mention["id"],
                })
            snapshots = ref.get("message_snapshots")
            ref_forwarded = snapshots[0] if snapshots else None
            if ref_forwarded:
                # additional text with forwarded message is sent separately
                ref["content"] = f"[Forwarded]: {ref_forwarded.get("content", "")}"
                ref["embeds"] = ref_forwarded.get("embeds", [])
                ref["attachments"] = ref_forwarded.get("attachments", [])
            ref["content"], ref["embeds"] = replace_fake_emojis(ref.get("content", ""), ref.get("embeds"))
            reference_embeds, _ = prepare_embeds(ref["embeds"], "")
            reference_embeds.extend(convert_attachments(ref.get("attachments")))   # keep attachments in same place as embeds
            ref, reference_embeds = content_to_attachment(ref, reference_embeds)
            reference = {
                "id": ref["id"],
                "timestamp": ref["timestamp"],
                "content": ref["content"],
                "mentions": ref_mentions,
                "user_id": ref["author"]["id"],
                "username": ref["author"]["username"],
                "global_name": ref["author"].get("global_name"),
                "nick": None,   # fluxer messages have no member data
                "embeds": reference_embeds,
                "stickers": convert_stickers(ref.get("stickers")),
            }
        else:   # reference message is deleted
            reference = {
                "id": None,
                "content": "Deleted message",
            }
    else:
        reference = None

    # reactions
    reactions = []
    for reaction in message.get("reactions", []):
        reactions.append({
            "emoji": reaction["emoji"]["name"],
            "emoji_id": reaction["emoji"].get("id"),
            "count": reaction["count"],
            "me": reaction.get("me", False),
        })

    # forwarded messages
    snapshots = message.get("message_snapshots")
    forwarded = snapshots[0] if snapshots else None
    if forwarded:
        # additional text with forwarded message is sent separately
        message["content"] = f"[Forwarded]: {forwarded.get("content", "")}"
        message["embeds"] = forwarded.get("embeds", [])
        message["attachments"] = forwarded.get("attachments", [])
        message["mention_roles"] = forwarded.get("mention_roles", [])
        stickers = forwarded.get("stickers", [])
    else:
        stickers = message.get("stickers", [])

    # special message types
    message = prepare_special_message_types(message)

    # embeds and attachments
    message["content"], message["embeds"] = replace_fake_emojis(message.get("content", ""), message.get("embeds"))
    embeds, message["content"] = prepare_embeds(message["embeds"], message["content"])
    embeds.extend(convert_attachments(message.get("attachments")))   # keep attachments in same place as embeds (attachments have no "main_url")
    message, embeds = content_to_attachment(message, embeds)

    # mentions
    mentions = []
    users = {x["id"]: x for x in message.get("users", []) + message.get("mentions", [])}
    for mention in message.get("mentions", []):
        if isinstance(mention, str):
            mention = users.get(mention, {"id": mention})   # noqa
        mentions.append({
            "username": mention.get("username"),
            "global_name": mention.get("global_name"),
            "id": mention["id"],
        })

    message_dict = {
        "id": message["id"],
        "channel_id": message["channel_id"],
        "guild_id": message.get("guild_id"),
        "timestamp": message["timestamp"],
        "edited": bool(message.get("edited_timestamp")),
        "content": message["content"],
        "mentions": mentions,
        "mention_roles": message.get("mention_roles", []),
        "mention_everyone": message.get("mention_everyone", False),
        "user_id": message["author"]["id"],
        "username": message["author"]["username"],
        "global_name": message["author"].get("global_name"),
        "nick": None,   # fluxer messages have no member data
        "referenced_message": reference,
        "reactions": reactions,
        "embeds": embeds,
        "stickers": convert_stickers(stickers),   # {name, id, format_type}
        "interaction": None,   # fluxer has no interactions
        "avatar": message["author"].get("avatar"),   # removed just before message is added to the chat
    }
    if "bot" in message["author"]:
        message_dict["bot"] = 1   # there are no ephemeral messages in fluxer
    if "webhook_id" in message:
        message_dict["webhook"] = True
    return message_dict


def prepare_messages(data, have_channel_id=False, avatars=False):
    """Prepare list of messages"""
    messages = []
    for message in data:
        ready_message = prepare_message(message)
        if not avatars:
            del ready_message["avatar"]
        messages.append(ready_message)
        if have_channel_id:
            messages[-1]["channel_id"] = message["channel_id"]
    return messages


def prepare_special_message_types(message):
    """Generate message contents for all message types"""
    msg_type = message.get("type", 0)
    chat = "thread" if "guild_id" in message else "group"
    if msg_type == 1:   # RECIPIENT_ADD
        mentions = message.get("mentions")
        name = mentions[0].get("username") or "Unknown" if mentions else "Unknown"
        content = f"> *Added {name} to the {chat}.*"
    elif msg_type == 2:   # RECIPIENT_REMOVE
        mentions = message.get("mentions")
        name = mentions[0].get("username") or "Unknown" if mentions else "Unknown"
        content = f"> *Removed {name} from the {chat}.*"
    elif msg_type == 3:   # CALL
        content = "> *Started a call.*"
        if message.get("call") and message["call"].get("ended_timestamp"):
            content = "> *Call ended*"
    elif msg_type == 4:   # CHANNEL_NAME_CHANGE
        content = f"> *Changed the {chat} name to {message.get("content", "")}.*"
    elif msg_type == 5:   # CHANNEL_ICON_CHANGE
        content = "> *Changed the group icon.*"
    elif msg_type == 6:   # CHANNEL_PINNED_MESSAGE
        content = "> *Pinned a message to this channel.*"
    elif msg_type == 7:   # USER_JOIN
        content = "> *Joined the community.*"
    elif msg_type == 12:   # CHANNEL_FOLLOW_ADD
        content = f"> *Added {message.get("content", "")} to this channel. Its most important updates will show up here.*"
    elif msg_type == 18:   # THREAD_CREATED
        content = f"> *Started a thread: {message.get("content", "")}.*"
    elif msg_type == 21:   # THREAD_STARTER_MESSAGE
        content = "> *Start of a thread*"
    else:   # 0 DEFAULT, 19 REPLY and unknown
        return message
    message["content"] = content
    return message


def is_relevant_message(op, message, current_channel_id, channel_cache, guilds, my_id, my_all_roles):
    """
    Check if message is relevant and should be further processed.
    - Message is in current or cached channel
    - Message should ping
    """
    channel_id = message["channel_id"]

    # check if message is in current channel
    if channel_id == current_channel_id:
        return True

    # check if its cached
    for channel in channel_cache:
        if channel[0] == channel_id:
            return True

    # next part only for message_create
    if op != "MESSAGE_CREATE":
        return False

    # if its my message from other device
    if message["author"]["id"] == my_id:
        return False

    # skip muted and check message_notifications for this channel
    guild_id = message.get("guild_id")
    message_notifications = 2   # 0 - all messages, 1 - only mentions, 2 - nothing
    for guild in guilds:
        if guild["guild_id"] == guild_id:
            if guild.get("muted"):
                return False
            for channel in guild["channels"]:
                if channel_id == channel["id"]:
                    if channel.get("muted") or channel.get("hidden"):
                        return False
                    message_notifications = channel.get("message_notifications", 2)
                    if message_notifications >= 10:
                        message_notifications -= 10
                    if message_notifications == 0:
                        return True
                    if message_notifications == 2:
                        return False
                    break
            break

    # if should ping
    mentions = []
    if message.get("mentions"):
        for mention in message["mentions"]:
            mentions.append(mention["id"])
    # select my roles from same guild as message
    my_roles = []
    for guild in my_all_roles:
        if guild["guild_id"] == guild_id:
            my_roles = guild["roles"]
    # simplified logic to reduce cpu cost
    if message.get("mention_everyone") or bool([i for i in my_roles if i in message.get("mention_roles", [])]) or my_id in mentions or not guild_id:
        return True

    return False
