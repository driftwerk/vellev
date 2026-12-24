# A scaled run on a rented server (DW-638)

Nothing here creates a server, and nothing here may touch a production server, login or token.

## What the owner arranges first

- A **new, empty Hetzner project used only for this test**. The token on the server can delete anything in its project, so `install-reaper.sh` refuses a project with any other server, and `armed.sh` refuses to start a run if the project holds any server but this one or any volume without this run's label. Use a project token with read & write rights, never a production one.
- Every resource the server owns (server, volumes, addresses) carries the label `bench=dw-638`. `install-reaper.sh` puts it on the server; the owner puts it on the rest.
- `DEST`: where results are copied to, as rsync takes it. It must be a host that is **not this server and not a production host**, with a directory of its own for this run (a second run into the same directory would overwrite the first). Its host key must already be known to the server (copies run non-interactively, `BatchMode`). `ship.sh check DEST` writes a probe file there before the run starts; that is all that can be checked from here, that it is not production is the owner's to guarantee.
- A second, read-only token on the machine that runs `verify-gone.sh`.

## Safeguards

| Safeguard | Where |
|---|---|
| The server deletes itself before the spend cap, even with the session and the devbox gone | `budget.sh` (hours that fit the cap with VAT), `install-reaper.sh` (cloud-init, first thing: fixes an absolute deadline = creation time from the API + hours - 10 min, checks the token with a real write, caches the server id, refuses a delete-protected server or a project with other servers, cuts containers off the metadata service), `reaper.sh` (a systemd timer looks every minute; past the deadline it deletes the server, waits until the API says 404, retries on any error and logs the status, then deletes the volumes and addresses carrying the label). A reboot or hang cannot move the deadline. `run.sh` refuses to start unless `armed.sh` passes |
| Each phase's figures leave the server as they are made | `ship.sh loop` every 30 s (own process group, started by `run.sh`), `ship.sh once` (tried 5 times) from the exit path however the run ends; the bench logs every recall pass, timed point and disk report to `run.log`; `results.json` appears when an engine finishes |
| A settle past 1.8 h stops the run | `run.sh` passes `--settle-within-secs 6480`; the bench stops with an error (per settle, not the whole run; the whole run is bounded by the deadline above) and the exit path ships what there is |
| After the run the server is deleted by `run.sh` itself | only if the last copy succeeded (`KEEP_SERVER=1` to keep it); otherwise it stays until its deadline so the figures can be fetched |
| Server, disks and address really gone | `verify-gone.sh SERVER_ID LABEL [KIND/ID ...]` from another machine: the ids `armed.sh` recorded in `resources.txt` (shipped with the results) and every resource with the label must be not found; a token that cannot list the project's servers is refused; an API that does not answer is an error |

## Limits, stated plainly

- **Billing is unconfirmed.** Hetzner is believed to bill a started hour whole, so `budget.sh` answers whole hours by default (6 h at CCX53 €0.7267, VAT 19% assumed, USD 1.0678 per euro: $5.54 with VAT). `BILLED_BY=minute` gives 6.4 h. If Hetzner bills by the minute, change the default. The rates are inputs to check, not facts. `armed.sh` prices with these defaults, not the real server type: set `PRICE_EUR_HOUR` for a dearer one.
- The 10 minutes of margin is spent if the API is down at the deadline for longer; the reaper keeps trying.
- Snapshots, images, networks, firewalls and SSH keys are not created by a run and not checked.
- The token is in no command line (curl is given `-H @file`), log or repository. It is on the server in `/etc/bench` (root only) and, if passed through cloud-init user-data, in the user-data: containers are cut off from the metadata service, but delete the project's token after the test.
