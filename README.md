# Donaflux
Donacord Fluxer compatibility extension.  
This extension allows donacord to selectively connect to either discord or fluxer instances.  
All you have to do is set custom host in profile manager to one of fluxer instances (eg. `fluxer.com`).  
This extension completely replaces core parts of donacord for communicating with host, which is very fragile so bugs and crashes may appear with some edge-case features.  
[Official Donaflux Fluxer server](https://fluxer.gg/FcwnOUZZ) (bridged to [official Discord server](https://discord.gg/judQSxw5K2)).

## Installing
See [official extensions documentation](https://github.com/sparklost/donacord/blob/main/docs/extensions.md#installing-extensions) for installing instructions.
Available options:
- Git clone into `Extensions` directory located in donacord config directory.
- Run `donacord -i https://github.com/sparklost/donacord-notify-mention`
- Or use donacord client-side command `install_extension sparklost/donacord-notify-mention`


## Login
In donacord profile manager, add new profile, set host to `fluxer.com` (or other instance), either paste token or login with email.  
If host requests email verification, **open the link from email in browser and retry logging in**. Do not paste it in url prompt.  
Only ToTP MFA method is supported. QR code login is disabled as its not supported by fluxer.  


## Configuration
All extension options are under `[main]` section in donacord config. This extension options are always prefixed with `ext_donaflux_`.

### Settings options
- `ext_donaflux_custom_hosts = []`  
    If this extension does not detect fluxer host in profile manager, it will shut down and allow donacord to continue connecting regularly.  
    By default only `fluxer.com` host is detected.  
    You can add your host address (no `https://`) in this list which will make it be detected as fluxer too.  
