#!/bin/bash
# Repair a Raspberry Pi's plain resolv.conf, keeping backups for rollback.
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Run this script with sudo." >&2
    exit 1
fi
if [ -L /etc/resolv.conf ]; then
    echo "resolv.conf is managed through a symlink; configure its network manager instead." >&2
    exit 1
fi

backup_dir=$(mktemp -d /var/backups/pixgrabber-dns.XXXXXX)
cp -a /etc/resolv.conf "$backup_dir/resolv.conf"
if [ -f /etc/dhcpcd.conf ]; then
    cp -a /etc/dhcpcd.conf "$backup_dir/dhcpcd.conf"
fi
rollback() {
    cp -a "$backup_dir/resolv.conf" /etc/resolv.conf
    if [ -f "$backup_dir/dhcpcd.conf" ]; then
        cp -a "$backup_dir/dhcpcd.conf" /etc/dhcpcd.conf
    fi
    echo "DNS repair failed; restored configuration from $backup_dir." >&2
}
trap rollback ERR

python3 - <<'PY'
import pathlib
import re
import subprocess

resolver = pathlib.Path('/etc/resolv.conf')
lines = [line for line in resolver.read_text().splitlines()
         if not line.strip().startswith(('nameserver ', 'options '))]
lines += ['nameserver 1.1.1.1', 'nameserver 8.8.8.8', 'options timeout:2 attempts:2']
resolver.write_text('\n'.join(lines) + '\n')

dhcp = pathlib.Path('/etc/dhcpcd.conf')
if dhcp.exists():
    route = subprocess.check_output(['ip', '-4', 'route', 'show', 'default'], text=True)
    interface = re.search(r'\bdev ([a-zA-Z0-9_.:-]+)', route)
    if not interface:
        raise RuntimeError('Cannot identify the default network interface')
    text = re.sub(r'\n?# BEGIN PixGrabber DNS\n.*?# END PixGrabber DNS\n?', '\n',
                  dhcp.read_text(), flags=re.S)
    dhcp.write_text(text.rstrip() + '\n\n# BEGIN PixGrabber DNS\n'
                    + 'interface ' + interface.group(1) + '\n'
                    + 'static domain_name_servers=1.1.1.1 8.8.8.8\n'
                    + '# END PixGrabber DNS\n')
PY

# Validate DNS and HTTPS without tokens or changing Telegram updates.
curl -4 --fail --silent --show-error --head --connect-timeout 5 --max-time 15 \
    https://api.telegram.org/ > /dev/null
trap - ERR
echo "DNS resolution and Telegram HTTPS verified. Backup: $backup_dir"
