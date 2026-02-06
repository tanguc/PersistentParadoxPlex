---
sidebar_position: 1
---

# Installation

## Homebrew (macOS / Linux)

```bash
brew tap tanguc/tap
brew install persistent_paradox_plex
```

## Pre-built binaries

Download from the [Releases page](https://github.com/tanguc/PersistentParadoxPlex/releases):

| Platform | Architecture | Download |
|----------|--------------|----------|
| Linux | x86_64 | `persistent_paradox_plex-linux-x86_64.tar.gz` |
| Linux | ARM64 | `persistent_paradox_plex-linux-aarch64.tar.gz` |
| macOS | Intel | `persistent_paradox_plex-darwin-x86_64.tar.gz` |
| macOS | Apple Silicon | `persistent_paradox_plex-darwin-aarch64.tar.gz` |
| Windows | x86_64 | `persistent_paradox_plex-windows-x86_64.zip` |

```bash
# linux/macOS example
curl -LO https://github.com/tanguc/PersistentParadoxPlex/releases/latest/download/persistent_paradox_plex-linux-x86_64.tar.gz
tar -xzf persistent_paradox_plex-linux-x86_64.tar.gz
sudo mv persistent_paradox_plex /usr/local/bin/
```

## Docker

```bash
docker pull tanguc/pplex:latest
docker run -p 7999:7999 -p 8000:8000 tanguc/pplex:latest
```

## From source

Requires Rust toolchain (stable).

```bash
git clone https://github.com/tanguc/PersistentParadoxPlex
cd PersistentParadoxPlex
cargo build --release
```

The binary will be at `target/release/persistent_paradox_plex`.
