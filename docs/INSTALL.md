# Installation

Each [GitHub release](https://github.com/brayniac/crucible/releases) has `.deb` and `.rpm` packages of the cache server for x86_64 and ARM64. There is no apt or yum repository, so install each new version the same way.

The packages need glibc 2.34 or later: Debian 12, Ubuntu 22.04, RHEL 9, Amazon Linux 2023, or newer. The server also needs Linux 6.0 or later, which some of these releases do not have by default.

## Download

Set `VERSION` to the release and `PACKAGE` to the file for your system from this table. The example is for Debian or Ubuntu on x86_64.

| System | x86_64 | ARM64 |
|---|---|---|
| Debian, Ubuntu | `crucible-server_${VERSION}-1_amd64.deb` | `crucible-server_${VERSION}-1_arm64.deb` |
| RHEL, Rocky, Fedora, Amazon Linux | `crucible-server-${VERSION}-1.x86_64.rpm` | `crucible-server-${VERSION}-1.aarch64.rpm` |

```bash
VERSION=0.5.1
PACKAGE=crucible-server_${VERSION}-1_amd64.deb
URL=https://github.com/brayniac/crucible/releases/download/v${VERSION}

curl -fLO "$URL/$PACKAGE"
curl -fLO "$URL/SHA256SUMS"
sha256sum --check --ignore-missing SHA256SUMS
```

The packages are not signed. The checksum detects a damaged download; it comes from the same place as the package, so it does not prove who built it.

## Install

```bash
# Debian, Ubuntu
sudo apt install "./$PACKAGE"

# RHEL, Rocky, Fedora, Amazon Linux
sudo dnf install "./$PACKAGE"
```

The package installs `/usr/bin/crucible-server` and an example configuration, `/etc/crucible/server.toml.example`. It does not install a systemd unit. If you write one, set `LimitMEMLOCK=infinity` in its `[Service]` section: zero-copy sends of large values are charged to the locked-memory limit (see [operations.md](operations.md#locked-memory-rlimit_memlock)).

## Building from source

If you prefer to build from source, see the [development guide](development.md).

```bash
# Clone the repository
git clone https://github.com/brayniac/crucible.git
cd crucible

# Build release binaries
cargo build --release

# Binaries are in target/release/
ls target/release/crucible-server
```

## Verifying installation

Check that the binary runs:

```bash
crucible-server --help
```

## Next steps

- [Configuration guide](configuration.md) - Configure the cache server
- [Operations guide](operations.md) - Running and monitoring in production
