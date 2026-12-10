import { NextResponse } from 'next/server';
import { getClient, query } from '@/lib/db';
import { driverJobWriteFromBody } from '@/lib/driver-job-fields';
import { clearDismissedDriverJob, dismissDriverJob, ensureDriverJobDismissedSchema } from '@/lib/driver-job-dismiss';
import { ensureDriverDiversionsSchema } from '@/lib/driver-diversions';
import { ensureDriverJobLogSchema } from '@/lib/driver-job-log';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';
import { ensureVworkGateUpdateSchema } from '@/lib/ensure-vwork-gate-update-schema';
import { ensureVworkJobFeedSchema } from '@/lib/ensure-vwork-job-feed-schema';
import { readJobLegs } from '@/lib/gate-proximity';
import { DRIVER_JOB_COLUMNS, type DriverJob } from '@/lib/driver-jobs';
import { fillGateGpsTimes } from '@/lib/fill-gate-gps';
import { captureKeysForJob } from '@/lib/driver-additional-questions';
import { customFieldNamesFor, enabledCustomFieldIndex } from '@/lib/driver-custom-field-display';
import { platesToConfirm } from '@/lib/truck-plates';
import { loadCurrentLocationSettings } from '@/lib/current-location-poll';

/** GET one driver job for the phone job page. */
export async function GET(request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    await ensureTblDriverJobsSchema();
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) {
      return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    }
    await fillGateGpsTimes(jobId);
    const rows = await query<DriverJob>(
      `SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`,
      [jobId],
    );
    const row = rows[0];
    if (!row) return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    const login = new URL(request.url).searchParams.get('login');
    const plates = row.step_0_click?.trim() ? null : await platesToConfirm(row, login);
    const legs = await readJobLegs(row);
    const driverJobPollSeconds = (await loadCurrentLocationSettings()).driverJobPollSeconds;
    const captureKeys = await captureKeysForJob(row.vwork_account, row.template);
    const customFieldNames = customFieldNamesFor(await enabledCustomFieldIndex(), row.vwork_account, row.template);
    return NextResponse.json({
      row: { ...row, customFieldNames },
      plates,
      legs,
      driverJobPollSeconds,
      captureKeys,
    });
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: msg }, { status: 500 });
  }
}

/** PATCH: edit the job fields. Step clicks are left as they are. */
export async function PATCH(request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    await ensureTblDriverJobsSchema();
    const { id } = await params;
    const jobIdNum = Number(id);
    if (!Number.isInteger(jobIdNum) || jobIdNum <= 0) {
      return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    }
    const body = (await request.json()) as Record<string, unknown>;
    const parsed = await driverJobWriteFromBody(body);
    if (!parsed.ok) return NextResponse.json({ error: parsed.error }, { status: 400 });
    const job = parsed.job;
    const rows = await query<DriverJob>(
      `UPDATE tbl_driver_jobs
       SET job_id = $2,
           truck_id = $3,
           imei = $4,
           driver = $5,
           planned_start_time = CAST(NULLIF($6, '') AS timestamp without time zone),
           winery_name = $7,
           vineyard_name = $8,
           winery_geo_fence = $9,
           vineyard_geo_fence = $10,
           vwork_account = $11
       WHERE id = $1
       RETURNING ${DRIVER_JOB_COLUMNS}`,
      [jobIdNum, job.jobId, job.truckId, job.imei, job.driver, job.plannedRaw ?? '', job.winery, job.vineyard, job.wineryFence, job.vineyardFence, job.vworkAccount],
    );
    const row = rows[0];
    if (!row) return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    return NextResponse.json({ row });
  } catch (err) {
    const code = (err as { code?: string }).code;
    if (code === '22007' || code === '22008') {
      return NextResponse.json(
        { error: 'Planned start must be a date and time, such as 2026-10-15 08:00' },
        { status: 400 },
      );
    }
    const msg = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: msg }, { status: 500 });
  }
}

/** DELETE: remove one job from the queue. ?reimport=1 leaves it free for the VWork feed to copy back. */
export async function DELETE(request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    await ensureTblDriverJobsSchema();
    await ensureDriverJobDismissedSchema();
    await ensureVworkJobFeedSchema();
    await ensureDriverJobLogSchema();
    await ensureDriverDiversionsSchema();
    await ensureVworkGateUpdateSchema();
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) {
      return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    }
    const reimport = new URL(request.url).searchParams.get('reimport') === '1';

    const client = await getClient();
    try {
      await client.query('BEGIN');
      const existing = await client.query<DriverJob>(
        `SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`,
        [jobId],
      );
      const row = existing.rows[0];
      if (!row) {
        await client.query('ROLLBACK');
        return NextResponse.json({ error: 'Job not found' }, { status: 404 });
      }
      const vworkJobId = String(row.job_id ?? '');
      if (reimport) await clearDismissedDriverJob(client, vworkJobId);
      else await dismissDriverJob(client, vworkJobId);
      await client.query(`DELETE FROM tbl_driver_job_log WHERE driver_job_id = $1`, [jobId]);
      await client.query(`DELETE FROM tbl_driver_job_diversions WHERE driver_job_id = $1`, [jobId]);
      await client.query(`DELETE FROM vwork_gate_updates WHERE driver_job_id = $1`, [jobId]);
      const deleted = await client.query(`DELETE FROM tbl_driver_jobs WHERE id = $1`, [jobId]);
      if ((deleted.rowCount ?? 0) < 1) {
        await client.query('ROLLBACK');
        return NextResponse.json({ error: 'Job not found' }, { status: 404 });
      }
      await client.query('COMMIT');
      const blocked = !reimport && vworkJobId.trim() !== '';
      return NextResponse.json({ ok: true, reimport, blocked, row });
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: msg }, { status: 500 });
  }
}
