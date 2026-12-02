# Report dispatcher

Starts the report workflows on time, instead of waiting for GitHub's own timer.

## Why

GitHub starts timed (cron) workflows whenever its shared scheduler gets round to
it. Across both report repos the typical delay grew from 1 hour in February 2026
to 5 hours in November, and on 1 December 2026 every monthly report started about
16 hours late. Six reports due that day never started at all.

A "start now" request (`workflow_dispatch`) is acted on within seconds. This
dispatcher sends those requests on our schedule.

## How it fits together

1. **The dispatcher starts each workflow on time.** `dispatch.py` holds the
   schedule for both repos (`perf-automation` and `clustering`), in UTC, at the
   same times as the workflows' own crons.
2. **GitHub's cron stays on as a backup.** If the dispatcher is down, the report
   still arrives, just late.
3. **Each workflow skips a report that already posted.** Its first job,
   `guard`, runs `.github/scripts/already_posted.py`: if the same workflow has a
   successful run since the start of the period (the 1st of the month or the
   Monday of the week, on the report's own clock), the run stops before posting.
   So whichever start comes first posts, and the later one does nothing.

To post a report again on purpose, start the workflow from the Actions tab with
**force** ticked. A failed run never blocks a retry: only a successful run counts.

## Setting it up

You need a fine-grained GitHub token:

- Resource owner: `ocdd-data`
- Repositories: `perf-automation` and `clustering` only
- Permissions: **Actions: read and write** (nothing else)
- Expiry: one year. Put the renewal date in a calendar.

### On the Mac Studio (where it runs today)

Only after both pull requests (this one and clustering's) are merged: until then
the workflows have no repeat check, so the dispatcher plus GitHub's timer would
post every report twice.

```
security add-generic-password -s tada-report-dispatcher -a "$USER" -w
git clone https://github.com/ocdd-data/perf-automation.git /tmp/perf-automation
bash /tmp/perf-automation/dispatcher/install_mac.sh
```

The first line prompts for the token. The installer copies the dispatcher to
`~/report-dispatcher`, loads the launchd job and prints when each report is next
due. Turn off automatic sleep (System Settings > Energy). To stop it:
`launchctl unload ~/Library/LaunchAgents/com.tada.report-dispatcher.plist`.

### Option A: a cloud scheduler

One rule per line of `SCHEDULE` in `dispatch.py`, each calling:

```
python dispatch.py start <repo> <workflow file>
```

with `GH_DISPATCH_TOKEN` from the scheduler's secret store. Or one rule every
10 minutes calling `python dispatch.py tick` with a persistent `DISPATCH_STATE`
path.

### Option B: any Mac, by hand (what install_mac.sh does)

1. Store the token in the login Keychain:
   `security add-generic-password -s tada-report-dispatcher -a "$USER" -w`
   (it prompts for the token).
2. Copy this folder somewhere permanent, e.g. `~/report-dispatcher`.
3. In `com.tada.report-dispatcher.plist`, replace `REPLACE_WITH_PATH` with that
   folder, copy the plist to `~/Library/LaunchAgents/`, and run
   `launchctl load ~/Library/LaunchAgents/com.tada.report-dispatcher.plist`.
4. The first tick writes `dispatch_state.json` and starts nothing. From then on
   it starts each workflow within 10 minutes of its due time. If the Mac was
   asleep, it catches up on wake (up to 24 hours back).
5. Check `dispatch.log`. `python3 dispatch.py list` shows when each workflow is
   next due.

The Mac's own time zone does not matter: the schedule is in UTC.

## Changing a schedule

Change the time in both places: the workflow's `cron:` line and its line in
`SCHEDULE`. Keep each report's guard period (`PERIOD`, `TZ_OFFSET_HOURS` in the
workflow) on the same clock as the report's own dates.
