# DAH — Debian App Hub

A lightweight, single-binary local web dashboard for managing all software sources on Debian from one browser tab:

- **Debian Official Repos (`apt`)**
- **Custom Third-Party APT Repos** (automatically detected via `apt-cache policy`)
- **Flatpak (Flathub)** (including one-click Flatpak + Flathub bootstrap)
- **Snap (Snapcraft)** (with automatic `--classic` confinement fallback)
- **Local AppImages** (auto-extracts real `.desktop` app names & icons, tracks GitHub Releases or direct URLs, and adds desktop menu entries)
- **Kernel & DKMS Guard** (monitors DKMS module builds across installed kernels, pins/holds `linux-image-amd64` when needed, and supports side-by-side test kernel staging)

## Quick Install

    git clone https://github.com/pink-blancmange/dah.git
    cd dah
    ./install.sh

Then open **http://127.0.0.1:8750** (or launch **Debian App Hub** from your desktop application menu).

## Requirements

- Debian 12 / 13 (`amd64`)
- Go 1.21+ (to build from source)
- Passwordless `sudo` rule in `/etc/sudoers.d/dah` for non-interactive package operations:

    YOUR_USER ALL=(root) NOPASSWD: /usr/bin/apt-get, /usr/bin/apt-mark, /usr/bin/snap, /usr/sbin/dkms

## Configuration

Config is stored at `~/.config/dah/config.json`:

    {
      "appImageDir": "/home/user/Applications",
      "dkmsModules": []
    }

- Leave `"dkmsModules": []` empty to auto-detect all active DKMS modules on your machine, or specify a list such as `["nvidia", "wl"]` in the **Kernel** tab.
