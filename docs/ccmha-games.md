# Minor hockey games file (`ccmha_games.json`)

`ccmha.html` and the MHL display show minor hockey games at Amherst Stadium from this file: today and the next
7 days. `scripts/publish_ccmha.py` builds it on `cubuntucanteen` from the GrayJay snapshot already saved there,
and commits it to `main`. It never contacts GrayJay. The one daily fetch belongs to
[my-web-scrapers#652](https://github.com/ThomasMcCrossin/my-web-scrapers/issues/652).

- **Time shown:** `generated_at` is when the snapshot was captured, so the page says how old the schedule is.
- **Refusals:** an incomplete snapshot, or one more than 36 hours old, publishes nothing and the service fails.
  The last file stays online, and the page marks it as old.
- **Sides:** GrayJay lists the visitor first, and the file calls that side `home_team`. That is the file's
  long-standing layout.
- **Push access:** the host's own GitHub SSH key. There is no separate deploy key.

## Install

On `cubuntucanteen`, where `SHA` is the approved commit on `main`:

```
ops/runtime/install_runtime.sh --deploy --release SHA --skip-npm
cd ~/.local/share/amherst-display/runtime
python3 scripts/publish_ccmha.py --dry-run
install -m 644 ops/systemd/ccmha-games.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user start ccmha-games.service
systemctl --user enable --now ccmha-games.timer
```

The runtime clone is shared with the other units in this repository. Read "First install" in
[the hockey database runbook](hockey-db.md) before updating it.

## Rollback

```
systemctl --user disable --now ccmha-games.timer
rm ~/.config/systemd/user/ccmha-games.{service,timer}
systemctl --user daemon-reload
```

The last published file stays online and the page marks it as old after 36 hours.
