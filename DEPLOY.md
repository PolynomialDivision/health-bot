# health-bot: Deployment Guide

## Where we left off

All security fixes are implemented and compiling clean. The bot is ready to deploy.
Pick up from Step 1.

---

## Step 1: Generate a dedicated SSH key for the bot

On your laptop (not on Unraid):

```bash
ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519_healthbot -C "health-bot" -N ""
```

This creates two files:
- `~/.ssh/id_ed25519_healthbot`: private key (goes into the Docker container)
- `~/.ssh/id_ed25519_healthbot.pub`: public key (goes onto Unraid)

---

## Step 2: Install health-collect on Unraid

The script is versioned in house-infra: `scripts/unraid/health-collect.sh` (its test is
`tests/test_health_collect.py` there; this repository no longer has a copy). A command
health-bot starts to send, or a `docker inspect` field `parse_docker` starts to read, is a
change there first: the script answers only the fields the parser reads (never a
container's Env, house-infra docs/INFRASTRUCTURE-REVIEW.md SEC-10), and
`src/providers/unraid/testdata/docker-inspect-{full,projected}.json` are copies of its test
fixtures (`projected_inspect_parses_like_the_full_one`).

`/usr/local/bin` is in RAM on Unraid: the script lives on the flash drive
(`/boot/config/health-collect`) and `/boot/config/go` copies it at every boot
(`cp /boot/config/health-collect /usr/local/bin/health-collect` and
`chmod +x /usr/local/bin/health-collect`). Install or update both copies:

```bash
scp house-infra/scripts/unraid/health-collect.sh root@192.168.100.41:/boot/config/health-collect
ssh root@192.168.100.41 "install -m 700 -o root -g root /boot/config/health-collect /usr/local/bin/health-collect"
```

Verify it's there:
```bash
ssh root@192.168.100.41 "ls -la /usr/local/bin/health-collect; grep -n health-collect /boot/config/go"
```

Install a new health-collect before the health-bot release that needs it: it also accepts
the commands of the release before.

---

## Step 3: Add the bot key to Unraid's authorized_keys (ForceCommand)

```bash
PUBKEY=$(cat ~/.ssh/id_ed25519_healthbot.pub)
ssh root@192.168.100.41 "echo 'command=\"/usr/local/bin/health-collect\",no-pty,no-port-forwarding,no-X11-forwarding,no-agent-forwarding,no-user-rc ${PUBKEY}' >> /boot/config/ssh/root/authorized_keys"
```

Verify the entry was added correctly:
```bash
ssh root@192.168.100.41 "tail -1 /boot/config/ssh/root/authorized_keys"
```

It should look like:
```
command="/usr/local/bin/health-collect",no-pty,... ssh-ed25519 AAAA... health-bot
```

Test that the restriction works (should return an error, NOT a shell):
```bash
ssh -i ~/.ssh/id_ed25519_healthbot root@192.168.100.41 "rm -rf /"
# Expected: "health-collect: command not permitted: rm -rf /"
```

Test that an allowed command works:
```bash
ssh -i ~/.ssh/id_ed25519_healthbot root@192.168.100.41 "cat /proc/uptime"
# Expected: uptime output like "123456.78 234567.89"
```

---

## Step 4: Get the host key for MITM protection

```bash
ssh-keyscan -t ed25519 192.168.100.41 2>/dev/null | awk '{print $3}'
```

Copy the output (looks like `AAAAC3NzaC1lZDI1NTE5AAAA...`): you'll need it in Step 6.

---

## Step 5: Build the Docker image

```bash
cd ~/health-bot
docker build -t backwarmetro/health-bot:latest .
```

---

## Step 6: Create the config file

```bash
cp ~/health-bot/config.example.toml ~/health-bot/config.toml
```

Edit `config.toml` and fill in:

```toml
[matrix]
homeserver   = "https://your-matrix-server.com"
user_id      = "@health-bot:your-matrix-server.com"
access_token = "syt_..."
device_id    = "HEALTHBOT01"

[security]
allowed_inviters = ["@sam:your-matrix-server.com"]
admin_users      = ["@sam:your-matrix-server.com"]
encryption_strategy = "identity_based"

[rooms]
room_id = "!your-room-id:your-matrix-server.com"

[unraid]
name     = "NAS"
host     = "192.168.100.41"
port     = 22
username = "root"
key_path = "/app/keys/id_ed25519"
timeout_secs = 30
# Paste the output from Step 4 here:
known_host_key = "AAAAC3NzaC1lZDI1NTE5AAAA..."

[schedule]
daily_report_time  = "08:00"
weekly_summary_day = 1
timezone           = "Europe/Berlin"
poll_interval_secs = 60

[thresholds]
disk_temp_warning_c    = 50
disk_temp_critical_c   = 60
storage_warning_pct    = 85
storage_critical_pct   = 95
memory_warning_pct     = 85
backup_stale_hours     = 25
docker_restart_warning = 5
smart_realloc_warning  = 100

[alerts]
cooldown_secs = 3600

[[backups]]
name          = "MariaDB"
path          = "/mnt/user/backup/mariadb"
pattern       = "*.sql.gz"
max_age_hours = 25
```

---

## Step 7: Copy files to Unraid for Docker deployment

```bash
# Create dirs on Unraid
ssh root@192.168.100.41 "mkdir -p /mnt/user/appdata/health-bot/store /mnt/user/appdata/health-bot/config /mnt/user/appdata/health-bot/keys"

# Copy the private key (bot's SSH identity)
scp ~/.ssh/id_ed25519_healthbot root@192.168.100.41:/mnt/user/appdata/health-bot/keys/id_ed25519
ssh root@192.168.100.41 "chmod 600 /mnt/user/appdata/health-bot/keys/id_ed25519 && chown 1000 /mnt/user/appdata/health-bot/keys/id_ed25519"

# Copy the config
scp ~/health-bot/config.toml root@192.168.100.41:/mnt/user/appdata/health-bot/config/config.toml
```

---

## Step 8: Push the Docker image to registry and run on Unraid

```bash
# Push image
docker push backwarmetro/health-bot:latest
```

Then on Unraid, either via the UI (Add Container) or SSH:

```bash
ssh root@192.168.100.41 "docker run -d \
  --name health-bot \
  --restart unless-stopped \
  -v /mnt/user/appdata/health-bot/store:/app/store \
  -v /mnt/user/appdata/health-bot/config:/app/config:ro \
  -v /mnt/user/appdata/health-bot/keys:/app/keys:ro \
  backwarmetro/health-bot:latest"
```

---

## Step 9: Verify it's running

```bash
ssh root@192.168.100.41 "docker logs health-bot --tail 30"
```

Expected output contains:
```
INFO health_bot: Initial sync complete, health-bot online
```

---

## Step 10: Test in Matrix

Send `!health` in the configured room. You should get a health summary within a few seconds.

Send `!health system` and `!health disks` to verify data collection is working.

---

## Alerts in the room

The alerts one check finds are one message (critical ones first). When an issue has been
gone for 30 minutes, its line is edited to `✅ … (resolved after …)`; the edit notifies
nobody. After the cooldown an alert that is still there is repeated as `🔁 Still active` in
that message's thread. An admin's 🔕 on the message (the bot puts one there as a button)
acknowledges the alerts on it for 30 days: no repeats, and no new message when one comes back
within 7 days of being gone, until it gets worse (a higher level; more reallocated or pending
sectors or parity errors), which is said in the thread as `📈 Worse than when acknowledged`.
Taken back, it ends. The daily report names what is acknowledged in one line. `!health alerts`
lists each acknowledged alert with `🔕 acknowledged until <day date time>, sooner if it gets
worse` (in the bot's zone); when the server does not say within 5 seconds, the answer ends with
`⚠️ Could not read the 🔕 acknowledgements just now.`. `[alerts] one_message = false`
gives every alert a message of its own again (repeated as a new message, nothing when it is
resolved), `mute_reaction = false` drops the 🔕.

An alert joins an open message (its `group` or `parent` annotation) only through one of its own
`kind`. A `kind: data` warning is no message: the daily report lists it under the 📡 line until
it has lasted more than 24 hours at a report. `[docker] disabled_stacks` names the stacks
switched off on purpose: their containers (label `house-infra.stack`) are never an issue.

---

## Troubleshooting

**"SSH host key mismatch"**: re-run Step 4 and update `known_host_key` in config.toml, then restart the container.

**"command not permitted"**: a command the bot is sending isn't in the allowlist. Check `docker logs health-bot` for the exact command string and compare to house-infra `scripts/unraid/health-collect.sh`.

**"SSH authentication failed"**: check that the key in `/mnt/user/appdata/health-bot/keys/id_ed25519` matches the public key in Unraid's `authorized_keys`, and that the file is `chmod 600` owned by uid 1000.

**Bot joins but no data**: run `RUST_LOG=health_bot=debug` as an env var in the container to see every SSH command being sent.

---

## Key locations

| File | Location |
|------|----------|
| Bot SSH private key | `/mnt/user/appdata/health-bot/keys/id_ed25519` |
| Bot config | `/mnt/user/appdata/health-bot/config/config.toml` |
| Bot state (Matrix session) | `/mnt/user/appdata/health-bot/store/` |
| Allowlist script | `/usr/local/bin/health-collect` (on Unraid) |
| Authorized keys | `/boot/config/ssh/root/authorized_keys` (on Unraid) |
