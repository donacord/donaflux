from donacord import perms

PIN_MESSAGES = 1 << 51   # fluxer has separate permission for pinning
original_compute_permissions = perms.compute_permissions


def compute_permissions(guilds, this_guild_roles, this_guild_id, my_roles, my_id):
    """Run donacord permissions computation, then make allow_manage mean permission to pin messages"""
    guilds = original_compute_permissions(guilds, this_guild_roles, this_guild_id, my_roles, my_id)
    for guild in guilds:
        if guild["guild_id"] == this_guild_id and not guild.get("admin"):   # owner and admin have it all already
            for channel in guild["channels"]:
                if "perms_computed" in channel:
                    channel["allow_manage"] = perms.decode_permission(channel["perms_computed"], PIN_MESSAGES)
            break
    return guilds


def patch():
    """Replace compute_permissions in donacord.perms"""
    perms.compute_permissions = compute_permissions
