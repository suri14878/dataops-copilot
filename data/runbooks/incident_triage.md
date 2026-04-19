# Incident Triage Playbook

## Expected triage output

The bounded incident triage workflow should return:

1. Incident summary
2. Probable root cause
3. Impacted assets
4. Evidence used
5. Recommended remediation steps

## Triage heuristics

- If the latest failed asset is a Silver asset and quality checks include `allowed_values`, treat schema or domain drift as the primary hypothesis.
- If the latest failed asset is Bronze with no new files, treat ingestion inactivity as the primary hypothesis.
- If freshness checks fail, treat delayed upstream delivery as the primary hypothesis.
- Prefer evidence from the latest `quality_checks` rows, recent `run_metrics`, and any matching runbook section.
