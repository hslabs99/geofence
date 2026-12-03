import { getClient } from '@/lib/db';
import { DRIVER_JOB_COLUMNS, type DriverJob } from '@/lib/driver-jobs';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';

export type OpenJobResult =
  | { ok: true; row: DriverJob }
  | { ok: false; status: number; error: string; openJobId?: number };

async function readJob(client: { query: (sql: string, values: unknown[]) => Promise<{ rows: DriverJob[] }> }, jobId: number): Promise<DriverJob | null> {
  const found = await client.query(`SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`, [jobId]);
  return found.rows[0] ?? null;
}

/** Marks this unfinished job open for the driver. A second open job is refused. A finished job is only viewed. */
export async function claimDriverJob(jobId: number, driverKey: string): Promise<OpenJobResult> {
  await ensureTblDriverJobsSchema();
  const key = driverKey.trim().toLowerCase();
  if (!key) return { ok: false, status: 400, error: 'Sign in as a driver.' };

  const client = await getClient();
  try {
    await client.query('BEGIN');
    const locked = await client.query<{ id: number; opened_by: string | null; step_5_click: Date | string | null }>(
      `SELECT id, opened_by, step_5_click FROM tbl_driver_jobs WHERE id = $1 FOR UPDATE`,
      [jobId],
    );
    const job = locked.rows[0];
    if (!job) {
      await client.query('ROLLBACK');
      return { ok: false, status: 404, error: 'Job not found' };
    }
    if (job.step_5_click) {
      const row = await readJob(client, jobId);
      await client.query('COMMIT');
      if (!row) return { ok: false, status: 404, error: 'Job not found' };
      return { ok: true, row };
    }

    const others = await client.query<{ id: number; job_id: string }>(
      `SELECT id, job_id FROM tbl_driver_jobs
       WHERE id <> $1 AND lower(btrim(opened_by)) = $2 AND step_5_click IS NULL
       FOR UPDATE`,
      [jobId, key],
    );
    const other = others.rows[0];
    if (other) {
      await client.query('ROLLBACK');
      return {
        ok: false,
        status: 409,
        error: `Close job ${other.job_id} before opening another.`,
        openJobId: other.id,
      };
    }

    const heldBy = (job.opened_by ?? '').trim().toLowerCase();
    if (heldBy && heldBy !== key) {
      await client.query('ROLLBACK');
      return { ok: false, status: 409, error: 'Another driver has this job open.' };
    }

    await client.query(`UPDATE tbl_driver_jobs SET opened_by = $2 WHERE id = $1`, [jobId, key]);
    const row = await readJob(client, jobId);
    await client.query('COMMIT');
    if (!row) return { ok: false, status: 404, error: 'Job not found' };
    return { ok: true, row };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
}

/** Drops this driver's open mark so they can open a different job. */
export async function closeDriverJob(jobId: number, driverKey: string): Promise<OpenJobResult> {
  await ensureTblDriverJobsSchema();
  const key = driverKey.trim().toLowerCase();
  if (!key) return { ok: false, status: 400, error: 'Sign in as a driver.' };

  const client = await getClient();
  try {
    await client.query(
      `UPDATE tbl_driver_jobs SET opened_by = NULL WHERE id = $1 AND lower(btrim(opened_by)) = $2`,
      [jobId, key],
    );
    const row = await readJob(client, jobId);
    if (!row) return { ok: false, status: 404, error: 'Job not found' };
    return { ok: true, row };
  } finally {
    client.release();
  }
}
