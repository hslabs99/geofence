import { NextResponse } from 'next/server';
import { query } from '@/lib/db';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';
import { recordDriverClick } from '@/lib/driver-job-log';
import { DRIVER_JOB_COLUMNS, isPhoneLocalStamp, jobDetailsConfirmed, type DriverJob } from '@/lib/driver-jobs';
import { staffActorFromBody } from '@/lib/job-actor';
import { cleanPlate, platesToConfirm, savePlatesForTruckLogin, truckLoginFound } from '@/lib/truck-plates';
import { publishConfirmedJobIdentity } from '@/lib/vwork-job-identity';

/** POST: step 0. The driver types a name. Registrations start from the truck record, and the driver can change them. They go back to VWork. */
export async function POST(request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    await ensureTblDriverJobsSchema();
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) {
      return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    }

    const body = (await request.json()) as {
      at?: unknown;
      driverName?: unknown;
      truckId?: unknown;
      truckRego?: unknown;
      trailerRego?: unknown;
      login?: unknown;
      control?: unknown;
    };
    const actor = body.control === true ? await staffActorFromBody(body) : null;
    if (body.control === true && !actor) {
      return NextResponse.json({ error: 'Only an admin can control this job.' }, { status: 403 });
    }
    const at = typeof body.at === 'string' ? body.at.trim() : '';
    if (!isPhoneLocalStamp(at)) {
      return NextResponse.json({ error: 'Step time must be YYYY-MM-DD HH:MM:SS' }, { status: 400 });
    }
    const driverName = typeof body.driverName === 'string' ? body.driverName.trim() : '';
    if (!driverName) {
      return NextResponse.json({ error: 'Enter the driver name.' }, { status: 400 });
    }
    if (driverName.length > 80) {
      return NextResponse.json({ error: 'That name is too long.' }, { status: 400 });
    }

    const existing = await query<DriverJob>(
      `SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`,
      [jobId],
    );
    const current = existing[0];
    if (!current) return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    if (current.step_1_click?.trim()) {
      return NextResponse.json({ error: 'Job details are locked after the job has started.' }, { status: 409 });
    }
    const typedTruckId = typeof body.truckId === 'string' ? body.truckId.trim().slice(0, 50) : '';
    const truckId = typedTruckId || current.truck_id?.trim() || '';
    if (!truckId) {
      return NextResponse.json({ error: 'Enter the truck ID.' }, { status: 400 });
    }
    const login = typeof body.login === 'string' ? body.login.trim() : '';
    const plates = await platesToConfirm(current, login);
    const typedTruck = cleanPlate(typeof body.truckRego === 'string' ? body.truckRego : '').slice(0, 20);
    const truckRego = typedTruck || plates.truckRego;
    if (!truckRego) {
      return NextResponse.json({ error: 'Enter the truck registration.' }, { status: 400 });
    }
    const typedTrailer = typeof body.trailerRego === 'string' ? cleanPlate(body.trailerRego).slice(0, 20) : plates.trailerRego;
    const trailer = typedTrailer || 'NA';

    const rows = await query<DriverJob>(
      `UPDATE tbl_driver_jobs
       SET step_0_click = CAST($2 AS timestamp without time zone),
           confirmed_driver = $3,
           truck_rego = $4,
           trailer_rego = $5,
           truck_id = $6
       WHERE id = $1 AND step_1_click IS NULL
       RETURNING ${DRIVER_JOB_COLUMNS}`,
      [jobId, at, driverName, truckRego, trailer, truckId],
    );
    const row = rows[0];
    if (!row) return NextResponse.json({ error: 'Job details are locked after the job has started.' }, { status: 409 });

    const published = await publishConfirmedJobIdentity(row);
    if (!published.sent) {
      await query(
        `UPDATE tbl_driver_jobs
         SET step_0_click = NULL, confirmed_driver = NULL, truck_rego = NULL, trailer_rego = NULL, truck_id = $2
         WHERE id = $1 AND step_1_click IS NULL`,
        [jobId, current.truck_id],
      );
      return NextResponse.json(
        { error: published.error ?? 'VWork did not take the truck ID, driver name, and registrations.' },
        { status: 502 },
      );
    }
    const detail = [truckId, driverName, truckRego, trailer].filter(Boolean).join(' · ');
    try {
      await recordDriverClick({
        driverJobId: jobId,
        at,
        step: 0,
        outcome: 'auto_accept',
        detail,
        actor,
      });
    } catch {
      // The confirmation is already stored. The log can be rebuilt from it.
    }
    const saveToLogin = await truckLoginFound(login);
    await savePlatesForTruckLogin(
      saveToLogin ? login : current.truck_id,
      { truckRego, trailerRego: trailer === 'NA' ? '' : trailer },
      saveToLogin ? null : current.imei,
    );
    return NextResponse.json({ row, confirmed: jobDetailsConfirmed(row) });
  } catch (err) {
    const code = (err as { code?: string }).code;
    if (code === '22007' || code === '22008') {
      return NextResponse.json({ error: 'Step time must be YYYY-MM-DD HH:MM:SS' }, { status: 400 });
    }
    const msg = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: msg }, { status: 500 });
  }
}
