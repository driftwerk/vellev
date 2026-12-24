# A scaled run on a rented server (DW-638)

Nothing here creates a server, and nothing here may touch a production server, login or token.

## What the owner arranges first

- A **new, empty Hetzner project used only for this test**. The token on the server can delete anything in its project, so `install-reaper.sh` refuses a project with any other server, and `armed.sh` refuses to start a run if the project holds any server but this one, any volume or floating address, or any primary address without `auto_delete`. Use a project token with read & write rights, never a production one.
- `install-reaper.sh` puts the label `bench=dw-638` on the server (`verify-gone.sh` looks for it).
- `DEST`: where results are copied to, as rsync takes it. It must be a host that is **not this server and not a production host**, with a directory of its own for this run (a second run into the same directory would overwrite the first). Its host key must already be known to the server (copies run non-interactively, `BatchMode`). `ship.sh check DEST` writes a probe file there before the run starts; that is all that can be checked from here, that it is not production is the owner's to guarantee.
- The token is **never put in the server's cloud-init / user-data** (the metadata service serves it, and cloud-init keeps it on disk). Create the server with cloud-init that installs nothing secret, then send the token over ssh straight away to a root-only file and run `install-reaper.sh HOURS FILE` (the deadline is counted from the server's creation time, so the minutes between do not matter). `armed.sh` reads the server's user-data and refuses to start if the token is in it.
- A second, read-only token on the machine that runs `verify-gone.sh`.

## Safeguards

| Safeguard | Where |
|---|---|
| The server deletes itself before the spend cap, even with the session and the devbox gone | `budget.sh` (hours that fit the cap with VAT), `install-reaper.sh` (cloud-init, first thing: fixes an absolute deadline = creation time from the API + hours - 10 min, checks the token with a real write, caches the server id, refuses a delete-protected server or a project with other servers, cuts containers off the metadata service), `reaper.sh` (a systemd timer looks every minute; past the deadline it deletes the server, waits until the API says 404, retries on any error and logs the status; it deletes nothing else). A reboot or hang cannot move the deadline. `run.sh` refuses to start unless `armed.sh` passes |
| Each phase's figures leave the server as they are made | `ship.sh loop` every 30 s (own process group, started by `run.sh`), `ship.sh once` (tried 5 times) from the exit path however the run ends; the bench logs every recall pass, timed point and disk report to `run.log`; `results.json` appears when an engine finishes |
| A settle past 1.8 h stops the run | `run.sh` passes `--settle-within-secs 6480`; the bench stops with an error (per settle, not the whole run; the whole run is bounded by the deadline above) and the exit path ships what there is |
| After the run the server is deleted by `run.sh` itself | only if the last copy succeeded (`KEEP_SERVER=1` to keep it); otherwise it stays until its deadline so the figures can be fetched |
| Server, disks and address really gone | `verify-gone.sh SERVER_ID LABEL [KIND/ID ...]` from another machine: the ids `armed.sh` recorded in `resources.txt` (shipped with the results) and every resource with the label must be not found; a token that cannot list the project's servers is refused; an API that does not answer is an error |

## Limits, stated plainly

- **Billing is unconfirmed.** Hetzner is believed to bill a started hour whole, so `budget.sh` answers whole hours by default (6 h at CCX53 €0.7267, VAT 19% assumed, USD 1.0678 per euro: $5.54 with VAT). `BILLED_BY=minute` gives 6.4 h. If Hetzner bills by the minute, change the default. The rates are inputs to check, not facts. `armed.sh` prices with these defaults, not the real server type: set `PRICE_EUR_HOUR` for a dearer one.
- The 10 minutes of margin is spent if the API is down at the deadline for longer. The reaper keeps trying (every 10 s, forever) until the API says the server is not found. Each extra hour costs about **$0.92 with VAT** (0.7267 x 1.19 x 1.0678; VAT assumed): the 6 h plan is $5.54, a 7th hour $6.46, so an outage of more than 10 minutes at the deadline is over the $6 cap.
- **No volume, no floating address.** The reaper runs on the server it deletes, so it cannot clean up after it. The test therefore uses the server's own disk (CCX53: 600 GB) and `armed.sh` refuses to start if the project has any volume or floating address at all, labelled or not, or any primary address without `auto_delete`. Disk fits: measured at 1M rows, Vellev's store (every merge generation) and its cache copy are 13 GiB each, so about 260 GiB extrapolated to 10M (Weaviate about 47 GiB), plus the fixture and image; that is extrapolated from one scale and the fixture size at 10M is not counted, so check it against 600 GB before renting. `verify-gone.sh`, run from outside, is what confirms nothing is left.
- Snapshots, images, networks, firewalls and SSH keys are not created by a run and not checked.
- The token is in no command line (curl is given `-H @file`), log or repository. It is on the server in `/etc/bench` (root only) only; delete the project's token after the test.
