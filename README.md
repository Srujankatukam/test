# Daily US C2C/C2H Job Pipeline

This repository now includes an automated daily pipeline that refreshes a **last-72-hours** job board focused on US C2C/C2H software roles (Java/full-stack/backend/cloud aligned).

## What gets generated

- `reports/latest_report.md` - most recent formatted report
- `reports/latest_jobs.json` - machine-readable latest jobs
- `reports/report_YYYY-MM-DD.md` - dated snapshot
- `reports/jobs_YYYY-MM-DD.json` - dated snapshot

## Run locally

```bash
python3 scripts/daily_job_pipeline.py --output-dir reports --max-jobs 300
```

## Daily automation

GitHub Actions workflow:

- `.github/workflows/daily-job-pipeline.yml`

Schedule:

- Runs every day at **09:15 UTC**
- Can also be triggered manually via **workflow_dispatch**

On each run it:

1. Installs dependencies
2. Runs the pipeline script
3. Commits refreshed report files (if changed)

## Notes

- Filter is strict: keeps jobs with posting timestamps in the last 72 hours.
- Only jobs with direct apply links are included.
- Vendor-weighted scoring is applied to rank opportunities.
