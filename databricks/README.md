# Databricks Free Edition port

Do this **after** the local Docker pipeline works end-to-end.

## What you need (free account)
1. Create a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account (no credit card).
2. Create a workspace and note:
   - Workspace URL
   - Personal access token (for optional CLI later)
3. Share the **workspace URL** with the agent when you are ready for this phase (do **not** paste secrets into chat if avoidable — paste into a local `.env` instead).

## Steps (high level)
1. Export a Silver sample from local Delta/Parquet (`scripts/export_silver_sample.sh` — added in this phase).
2. Upload to a **Unity Catalog Volume**.
3. Import notebooks under `databricks/notebooks/` (to be added):
   - SCD2 MERGE
   - Return/RTO fact MERGE
   - Gold GMV vs Net Revenue
4. Schedule a **Databricks Job**.
5. Publish an **AI/BI Dashboard** and keep the public/share link for interviews.

Spark AQE / shuffle tuning stays on the local Docker stack.
