# Score Status Tracker

A small Flask application for tracking course grade-entry status. It combines a
local course catalog with periodically polled pending-status data, records
status changes in SQLite, and provides a browser UI for filtering courses,
viewing teaching-class details, and checking trend history.

## Features

- Course search by grade, course code, teacher, course name, department, and
  entry status.
- Course-level aggregation with expandable teaching-class details.
- Background polling with a shared-memory cache.
- SQLite-backed status transition and trend tracking.
- On-demand lookup for known grade-entry timestamps.
- Frontend trend chart powered by Chart.js.
- Local query-history import and export in the browser.

## Requirements

- Python 3.10+
- Flask
- requests
- APScheduler

Install dependencies:

```bash
pip install -r requirements.txt
```

## Data Preparation

The app expects a local `course_data.json` file containing the full course list.
That file is intentionally ignored by Git because it may contain course,
teacher, and enrollment metadata.

One way to generate it is to export an authenticated course-list request as a
curl command from the browser developer tools, save it as:

```text
codex-input/course_data_fetch.sh
```

Then run:

```bash
python scripts/fetch_course_data.py
```

This writes `course_data.json` in the project root.

Important: `codex-input/course_data_fetch.sh` may contain cookies or other
session headers. Never commit it, share it, or paste it into public issues.

## Running

```bash
python app.py
```

Then open:

```text
http://127.0.0.1:5000
```

The app initializes `tracking.db` automatically and starts a background polling
task. The development server is intended for local use only.

## Ignored Local Files

These files and directories are intentionally not tracked:

- `codex-input/`: local captured requests, possibly including cookies.
- `course_data.json`: local course catalog data.
- `tracking.db`: local status and trend database.
- `__pycache__/`: Python bytecode cache.

Before publishing or sending patches, check that no sensitive local files are
staged:

```bash
git status --short
```

## Project Structure

```text
app.py                         Flask app, API routes, polling, cache, database logic
templates/index.html           Frontend page
scripts/fetch_course_data.py   Helper for generating course_data.json
requirements.txt               Python dependencies
```
