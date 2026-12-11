# DAH — Debian App Hub

A lightweight, single-binary local web dashboard for managing all software sources on Debian from one browser tab:

- **Debian Official Repos (`apt`)**
- **Custom Third-Party APT Repos** (automatically detected via `apt-cache policy`)
- **Flatpak (Flathub)** (including one-click Flatpak + Flathub bootstrap)
- **Snap (Snapcraft)** (with automatic `--classic` confinement fallback)
- **Local AppImages** (auto-extracts real `.desktop` app names & icons, tracks GitHub Releases or direct URLs, and adds desktop menu entries)
- **Kernel & DKMS Guard** (monitors DKMS module builds across installed kernels, pins/holds `linux-image-amd64` when needed, and supports side-by-side test kernel staging)

## Option 1: Install from Source (Recommended)

    git clone https://github.com/pink-blancmange/dah.git
    cd dah
    ./install.sh

`install.sh` automatically installs `golang-go` if missing, builds `~/.local/bin/dah`, sets up the desktop launcher and `dah.service`, and offers to configure `/etc/sudoers.d/dah` for passwordless package actions.

## Option 2: Prebuilt Binary (No Go Required)

Download `dah-linux-amd64` from the [GitHub Releases](https://github.com/pink-blancmange/dah/releases) page and set up the user service:

    mkdir -p ~/.local/bin ~/.config/systemd/user
    curl -fL https://github.com/pink-blancmange/dah/releases/latest/download/dah-linux-amd64 -o ~/.local/bin/dah
    chmod +x ~/.local/bin/dah

    cat > ~/.config/systemd/user/dah.service << 'EOF'
    [Unit]
    Description=DAH — Debian App Hub (Local Web UI)
    After=network.target

    [Service]
    Type=simple
    ExecStart=%h/.local/bin/dah
    Restart=on-failure
    RestartSec=3

    [Install]
    WantedBy=default.target
    EOF

    systemctl --user daemon-reload
    systemctl --user enable --now dah.service

To allow passwordless package actions from the web UI, add the `sudoers` rule:

    echo "$USER ALL=(root) NOPASSWD: /usr/bin/apt-get, /usr/bin/apt-mark, /usr/bin/snap, /usr/sbin/dkms" | sudo tee /etc/sudoers.d/dah && sudo chmod 0440 /etc/sudoers.d/dah

Once running, open **http://127.0.0.1:8750** (or launch **Debian App Hub** from your application menu if installed via `install.sh`).

## Requirements

- Debian 12 / 13 (`amd64`)

## Configuration

Config is stored at `~/.config/dah/config.json`:

    {
      "appImageDir": "/home/user/Applications",
      "dkmsModules": []
    }

- Leave `"dkmsModules": []` empty to auto-detect all active DKMS modules on your machine, or specify a list such as `["nvidia", "wl"]` in the **Kernel** tab.
