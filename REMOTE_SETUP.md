# Opening the dashboard from your computer

By default the dashboard listens only on the server's own loopback address. Reach it through your existing SSH connection.

## On the server (Bash)

```bash
scripts/lab.sh up
scripts/lab.sh url
```

## On your computer

**VS Code Remote:** open the Ports panel, choose Forward a Port and enter 18081. Open the printed link.

**Terminal (macOS, Linux or Windows PowerShell):** use the SSH host name you already use.

```bash
ssh -N -L 127.0.0.1:18081:127.0.0.1:18081 YOUR_SSH_HOST
```

Leave it open, then open the printed link in a browser.

## Optional: open it from other computers

Set `COMPOSE_FILE` and `BB_LAN_IP` in `.env` as described there, then run `scripts/lab.sh up`. `scripts/lab.sh url` then prints a second link. To undo it, remove both lines and run `scripts/lab.sh up` again.

Traffic is plain HTTP, and anyone with the access code can start and stop runs. Use this only on a network you trust.

## If it does not open

| What you see | Do this |
|---|---|
| Port 18081 busy on your computer | Use `-L 127.0.0.1:18082:127.0.0.1:18081` and change the port in the link to 18082 |
| Port busy on the server | Set another `BB_PORT` in `.env`, then `scripts/lab.sh up` |
| "Wrong access code" | Run `scripts/lab.sh url` again and use the whole link |
| "Connection lost, retrying" | The tunnel dropped. Reconnect it; the page catches up by itself and the run continues |

The link contains the access code. Do not paste it into chat or tickets.
