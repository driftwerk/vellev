# A scaled run on a rented server (DW-638)

Never a production server, never a production login: the owner arranges a project of its own with a token that can touch only that project.
Nothing here creates a server.

| Safeguard | Where |
|---|---|
| The server deletes itself before the spend cap, even with the session and the devbox gone | `budget.sh` (hours that fit the cap with VAT; started hours are paid whole by default), `install-reaper.sh` (cloud-init, first thing: a systemd timer from boot, three minutes early), `reaper.sh` (deletes this server through the API and retries until accepted); `run.sh` refuses to start unless `armed.sh` finds the timer active, the token in place and the deadline within `budget.sh`'s hours |
| Each phase's figures leave the server as they are made | `ship.sh loop` (every 30 s, started by `run.sh`) and `ship.sh once` (the exit trap, however the run ends); the bench logs every recall pass, timed point and disk report as it makes it; `DEST` is required |
| A settle past 1.8 h stops the run | `run.sh` passes `--settle-within-secs 6480`; the bench stops with an error, and the trap ships what there is |
| Server, disks and address really gone | `verify-gone.sh SERVER_ID LABEL`, from another machine with a read token: server not found, and no server, volume, primary IP or floating IP with the label |

Creating the server with a label (`bench=dw-638`) on every resource it owns is what makes the last check mean something: the owner must set it.
The rates in `budget.sh` (price, VAT, exchange) are inputs to be checked, not facts.
