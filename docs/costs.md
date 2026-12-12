# Costs

**Expected: about 0 SEK per month.** The data is tiny: roughly 10 rows per bank day, about
5,000 rows and well under 10 MB in total since 2025. Free-tier figures are from Google's Free
Tier page (checked 2026-11-18); exchange rate used: 1 USD ≈ 10 SEK.

| Service | Free tier (per month) | Usage here | Expected cost |
| --- | --- | --- | --- |
| BigQuery | 1 TiB queried, 10 GiB stored | MB-sized tables; queries scan MB | 0 |
| Cloud Storage | 5 GB, but only in us-east1/us-west1/us-central1 | under 10 MB in europe-north1, one upload per bank day | a few öre |
| Secret Manager | 6 active secret versions, 10,000 accesses | 1 version, a few accesses a day | 0 |
| Dataform | free; you pay only for the BigQuery it runs | see BigQuery | 0 |
| Cloud Logging | 50 GiB per project | very little | 0 |
| IAM, service accounts | free | | 0 |
| Riksbank API | free | 2 calls per bank day | 0 |
| Airflow (local Docker), Terraform, GitHub Actions (public repo), Looker Studio | free | | 0 |

## What would cost real money (avoided)

- **Cloud Composer** (managed Airflow): billed for its capacity around the clock. Even a small
  idle environment costs hundreds of dollars a month, which is why Airflow runs locally.
- Forgotten VMs, Cloud SQL instances, load balancers, NAT gateways or Dataproc clusters. This
  project creates none.
- `SELECT *` on large public BigQuery datasets: `LIMIT` does not reduce the bytes scanned.
  Beyond the free 1 TiB a month, on-demand queries cost about USD 6.25 per TiB.

## Guardrails

1. **Budget alerts** (for example at 50 and 100 SEK). They only send e-mails; they don't stop
   anything.
2. **BigQuery custom quota** "query usage per day" (for example 50 GiB). This is the real
   brake: queries fail instead of billing.
3. **One region** for everything (`europe-north1`): no cross-region transfer costs.
4. **Soft delete off** on the raw bucket: re-runs overwrite files, and soft-deleted copies
   would otherwise be kept and billed for 7 days.
5. **Tear down** with `terraform destroy` when not needed; rebuild with `terraform apply`.
6. Check the Billing report once a week.
