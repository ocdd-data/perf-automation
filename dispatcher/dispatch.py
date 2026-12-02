"""Start the report workflows on time, instead of waiting for GitHub's own cron.

GitHub's scheduler starts timed workflows late (1 hour in Feb 2026, 16 hours on
1 Dec 2026) and sometimes not at all. A "start now" request (workflow_dispatch)
is acted on within seconds. This script sends those requests on our schedule.

Two ways to run it:

  python dispatch.py tick
      Run every 10 minutes (launchd, cron, a cloud scheduler). Starts every
      workflow whose scheduled time has passed since its last start, looking
      back up to CATCH_UP_HOURS. A machine that was asleep at the due time
      catches up when it wakes. Remembers what it started in a state file.

  python dispatch.py start <repo> <workflow file>
      Start one workflow now. For schedulers that call one job per rule.

  python dispatch.py list
      Show the schedule and when each workflow is next due.

Every workflow keeps its GitHub cron as a backup and checks, before posting,
whether the period's report already went out (.github/scripts/already_posted.py),
so a second start for the same report does nothing.

Needs GH_DISPATCH_TOKEN: a fine-grained GitHub token with "Actions: read and
write" on ocdd-data/perf-automation and ocdd-data/clustering, nothing else.
Standard library only.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc
OWNER = "ocdd-data"
CATCH_UP_HOURS = 24
STATE_FILE = Path(os.environ.get("DISPATCH_STATE", Path(__file__).with_name("dispatch_state.json")))

# Same times as each workflow's own cron, in UTC (minute hour day-of-month month day-of-week).
SCHEDULE = [
  # repo,              workflow file,          cron (UTC)
  ("perf-automation", "month_hk.yml",          "11 0 1 * *"),   # 08:11 SGT on the 1st
  ("perf-automation", "month_th.yml",          "17 0 1 * *"),
  ("perf-automation", "month_kh.yml",          "23 0 1 * *"),
  ("perf-automation", "month_vn.yml",          "29 0 1 * *"),
  ("perf-automation", "month_sg.yml",          "41 0 1 * *"),
  ("clustering",      "monthly_rider.yml",     "43 0 1 * *"),
  ("clustering",      "monthly_ew.yml",        "51 0 1 * *"),
  # NY and the group reports wait for the US warehouse load (~11:00-12:40 UTC).
  ("perf-automation", "month_ny.yml",          "23 14 1 * *"),  # 22:23 SGT on the 1st
  ("perf-automation", "month_all_j.yml",       "23 14 1 * *"),
  ("perf-automation", "month_all_s.yml",       "23 14 1 * *"),
  ("perf-automation", "kpi.yml",               "23 14 1 * *"),
  ("perf-automation", "regional_ops.yml",      "23 14 1 * *"),
  ("perf-automation", "investor_data.yml",     "23 14 1 * *"),
  # Weekly. Sunday evening UTC is already Monday morning in SGT.
  ("clustering",      "weekly_ew.yml",         "9 20 * * 0"),   # Mon 04:09 SGT
  ("clustering",      "weekly-clustering.yml", "17 20 * * 0"),  # Mon 04:17 SGT
  ("perf-automation", "weekly_hk.yml",         "7 23 * * 0"),   # Mon 07:07 SGT
  ("perf-automation", "weekly_th.yml",         "13 23 * * 0"),
  ("perf-automation", "weekly_vn.yml",         "19 23 * * 0"),
  ("perf-automation", "weekly_ny.yml",         "23 14 * * 1"),  # Mon 22:23 SGT
]


def _field_matches(field, value):
  return field == "*" or any(int(part) == value for part in field.split(","))


def cron_matches(cron, moment):
  minute, hour, day, month, weekday = cron.split()
  return (_field_matches(minute, moment.minute) and _field_matches(hour, moment.hour)
          and _field_matches(day, moment.day) and _field_matches(month, moment.month)
          and _field_matches(weekday, (moment.weekday() + 1) % 7))


def latest_due(cron, now, look_back_hours=CATCH_UP_HOURS):
  """The most recent scheduled time at or before `now`, within the look-back window."""
  moment = now.replace(second=0, microsecond=0)
  for _ in range(look_back_hours * 60 + 1):
    if cron_matches(cron, moment):
      return moment
    moment -= timedelta(minutes=1)
  return None


def next_due(cron, now):
  moment = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
  for _ in range(60 * 24 * 32):
    if cron_matches(cron, moment):
      return moment
    moment += timedelta(minutes=1)
  return None


def start_workflow(repo, workflow, token, attempts=3):
  url = f"https://api.github.com/repos/{OWNER}/{repo}/actions/workflows/{workflow}/dispatches"
  body = json.dumps({"ref": "main"}).encode()
  for attempt in range(1, attempts + 1):
    request = urllib.request.Request(url, data=body, method="POST", headers={
      "Authorization": f"Bearer {token}",
      "Accept": "application/vnd.github+json",
      "Content-Type": "application/json",
    })
    try:
      with urllib.request.urlopen(request, timeout=30) as response:
        if response.status == 204:
          return True
    except urllib.error.HTTPError as error:
      log(f"{repo}/{workflow}: HTTP {error.code} on attempt {attempt}: {error.read()[:200]!r}")
      if error.code in (401, 403, 404, 422):  # bad token or workflow name; retrying will not help
        return False
    except Exception as error:
      log(f"{repo}/{workflow}: {error} on attempt {attempt}")
    time.sleep(10 * attempt)
  return False


def log(message):
  print(f"{datetime.now(UTC):%Y-%m-%d %H:%M:%S}Z {message}", flush=True)


def token():
  value = os.environ.get("GH_DISPATCH_TOKEN", "").strip()
  if not value:
    sys.exit("GH_DISPATCH_TOKEN is not set.")
  return value


def tick(now=None):
  now = now or datetime.now(UTC)
  if not STATE_FILE.exists():
    # First run: record what is already due as done, so setting this up does not
    # replay the last day's reports.
    state = {f"{r}/{w}": due.isoformat() for r, w, c in SCHEDULE if (due := latest_due(c, now))}
    STATE_FILE.write_text(json.dumps(state, indent=2))
    log(f"First run: wrote {STATE_FILE}. Nothing started; reports due from now on will be.")
    return

  state = json.loads(STATE_FILE.read_text())
  gh_token = None
  for repo, workflow, cron in SCHEDULE:
    key = f"{repo}/{workflow}"
    due = latest_due(cron, now)
    if due is None or state.get(key) == due.isoformat():
      continue
    gh_token = gh_token or token()
    late = int((now - due).total_seconds() // 60)
    if start_workflow(repo, workflow, gh_token):
      state[key] = due.isoformat()
      STATE_FILE.write_text(json.dumps(state, indent=2))
      log(f"started {key} (due {due:%Y-%m-%d %H:%M}Z, {late} min after)")
    else:
      log(f"FAILED to start {key} (due {due:%Y-%m-%d %H:%M}Z); will retry next tick")


def main(argv):
  command = argv[1] if len(argv) > 1 else ""
  if command == "tick":
    tick()
  elif command == "start" and len(argv) == 4:
    ok = start_workflow(argv[2], argv[3], token())
    log(f"{'started' if ok else 'FAILED to start'} {argv[2]}/{argv[3]}")
    sys.exit(0 if ok else 1)
  elif command == "list":
    now = datetime.now(UTC)
    for repo, workflow, cron in SCHEDULE:
      print(f"{repo:16} {workflow:22} {cron:12} next {next_due(cron, now):%Y-%m-%d %H:%M} UTC")
  else:
    sys.exit(__doc__)


if __name__ == "__main__":
  main(sys.argv)
