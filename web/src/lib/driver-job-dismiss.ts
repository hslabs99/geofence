import { execute, query } from '@/lib/db';
import { ensureVworkJobFeedSchema } from '@/lib/ensure-vwork-job-feed-schema';
import type { PoolClient } from 'pg';

let ensured = false;

/** Jobs removed from the queue. The VWork feed must not copy these job ids back in. */
export async function ensureDriverJobDismissedSchema(): Promise<void> {
  if (ensured) return;
  await execute(`
    CREATE TABLE IF NOT EXISTS tbl_driver_job_dismissed (
      job_id text PRIMARY KEY,
      dismissed_at timestamp without time zone NOT NULL DEFAULT clock_timestamp()
    )`);
  ensured = true;
}

/** Remember this job id so the VWork feed does not copy it back into the queue. */
export async function dismissDriverJob(client: PoolClient, jobId: string): Promise<void> {
  const key = jobId.trim();
  if (!key) return;
  await client.query(
    `INSERT INTO tbl_driver_job_dismissed (job_id)
     VALUES ($1)
     ON CONFLICT (job_id) DO UPDATE SET dismissed_at = clock_timestamp()`,
    [key],
  );
}

export type DismissedDriverJob = {
  jobId: string;
  dismissedAt: string;
  customer: string | null;
  worker: string | null;
  truckId: string | null;
  driverName: string | null;
  vineyard: string | null;
  winery: string | null;
  plannedStart: string | null;
  status: string | null;
  account: string | null;
  inFeed: boolean;
};

/** Blocked job ids, newest first, with the feed row when VWork still has that job. */
export async function listDismissedDriverJobs(): Promise<DismissedDriverJob[]> {
  await ensureDriverJobDismissedSchema();
  await ensureVworkJobFeedSchema();
  const rows = await query<{
    job_id: string;
    dismissed_at: string | null;
    customer: string | null;
    worker: string | null;
    truck_id: string | null;
    driver_name: string | null;
    vineyard_name: string | null;
    delivery_winery: string | null;
    planned_start_time: string | null;
    status: string | null;
    account: string | null;
    in_feed: boolean;
  }>(
    `SELECT d.job_id,
            to_char(d.dismissed_at, 'YYYY-MM-DD HH24:MI:SS') AS dismissed_at,
            f.customer,
            f.worker,
            f.truck_id,
            f.driver_name,
            f.vineyard_name,
            f.delivery_winery,
            f.planned_start_time,
            f.status,
            f.account,
            (f.job_id IS NOT NULL) AS in_feed
     FROM tbl_driver_job_dismissed d
     LEFT JOIN vwork_job_feed f ON btrim(f.job_id) = btrim(d.job_id)
     ORDER BY d.dismissed_at DESC, d.job_id`,
  );
  return rows.map((row) => ({
    jobId: row.job_id,
    dismissedAt: (row.dismissed_at ?? '').trim(),
    customer: row.customer,
    worker: row.worker,
    truckId: row.truck_id,
    driverName: row.driver_name,
    vineyard: row.vineyard_name,
    winery: row.delivery_winery,
    plannedStart: row.planned_start_time,
    status: row.status,
    account: row.account,
    inFeed: row.in_feed === true,
  }));
}

export async function clearDismissedDriverJob(client: PoolClient, jobId: string): Promise<void> {
  const key = jobId.trim();
  if (!key) return;
  await client.query(`DELETE FROM tbl_driver_job_dismissed WHERE btrim(job_id) = $1`, [key]);
}

/** Feed row is still waiting to be copied: not already queued, and not removed by hand. */
export function feedJobNotQueued(jobIdExpr: string): string {
  return `NOT EXISTS (
    SELECT 1 FROM tbl_driver_jobs queued
    WHERE btrim(queued.job_id) = btrim(${jobIdExpr})
  )
  AND NOT EXISTS (
    SELECT 1 FROM tbl_driver_job_dismissed dismissed
    WHERE btrim(dismissed.job_id) = btrim(${jobIdExpr})
  )`;
}
