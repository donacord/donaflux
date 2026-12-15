import logging

from donacord import discord, gateway

EXT_NAME = "donaflux"
EXT_VERSION = "0.1.0"
EXT_DONACORD_VERSION = "1.6.1"
EXT_DESCRIPTION = "An extension that lets Donacord connect to Fluxer servers"
EXT_SOURCE = "https://github.com/sparklost/donaflux"
logger = logging.getLogger(__name__)

FLUXER_HOSTS = ["fluxer.com"]


def check_host(host):
    """Check if provided host is fluxer, this is for auth.py early load"""
    if host in FLUXER_HOSTS:
        import fluxer_auth
        return fluxer_auth


class Extension:
    """Main extension class [EARLY INIT]"""

    def __init__(self, app):
        self.app = app
        custom_fluxer_hosts = app.config.get("ext_donaflux_custom_hosts", [])
        if self.app.custom_host not in FLUXER_HOSTS + custom_fluxer_hosts:
            logger.info("Host is not fluxer, extension is disabled")
            return

        # import here to not slow down if its not fluxer
        import fluxer_discord
        import fluxer_gateway
        import fluxer_perms

        gateway.Gateway = fluxer_gateway.Gateway
        discord.Discord = fluxer_discord.Discord
        discord.get_hosts = fluxer_discord.get_hosts
        fluxer_perms.patch()
