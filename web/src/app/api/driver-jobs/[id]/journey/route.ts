import { NextResponse } from 'next/server';
import { query } from '@/lib/db';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';
import { DRIVER_JOB_COLUMNS, type DriverJob } from '@/lib/driver-jobs';
import { staffActorFromBody } from '@/lib/job-actor';
import { savedPhotoError } from '@/lib/vwork-end-job-fields';

function yesNo(value: unknown): 'Yes' | 'No' | null | undefined {
  if (value == null || value === '') return null;
  if (value === 'Yes' || value === 'No') return value;
  return undefined;
}

/** POST: save one end-job answer. These can be entered at any stage before End job. */
export async function POST(request: Request, { params }: { params: Promise<{ id: string }> }) {
  try {
    await ensureTblDriverJobsSchema();
    const { id } = await params;
    const jobId = Number(id);
    if (!Number.isInteger(jobId) || jobId <= 0) {
      return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    }
    const body = (await request.json()) as {
      finalLoad?: unknown;
      containsMog?: unknown;
      weighbridgeWeight?: unknown;
      fieldDocket?: unknown;
      photo?: unknown;
      clearPhoto?: unknown;
      control?: unknown;
    };
    const actor = body.control === true ? await staffActorFromBody(body) : null;
    if (body.control === true && !actor) {
      return NextResponse.json({ error: 'Only an admin can control this job.' }, { status: 403 });
    }

    const existing = await query<DriverJob>(
      `SELECT ${DRIVER_JOB_COLUMNS} FROM tbl_driver_jobs WHERE id = $1`,
      [jobId],
    );
    const current = existing[0];
    if (!current) return NextResponse.json({ error: 'Job not found' }, { status: 404 });
    if (current.step_5_click?.trim()) {
      return NextResponse.json({ error: 'End job is already saved.' }, { status: 409 });
    }

    const sets: string[] = [];
    const values: unknown[] = [jobId];
    if ('finalLoad' in body) {
      const finalLoad = yesNo(body.finalLoad);
      if (finalLoad === undefined) return NextResponse.json({ error: 'Choose Yes or No for Final load.' }, { status: 400 });
      values.push(finalLoad);
      sets.push(`final_load = $${values.length}`);
    }
    if ('containsMog' in body) {
      const containsMog = yesNo(body.containsMog);
      if (containsMog === undefined) return NextResponse.json({ error: 'Choose Yes or No for Contains MOG.' }, { status: 400 });
      values.push(containsMog);
      sets.push(`contains_mog = $${values.length}`);
    }
    if ('fieldDocket' in body) {
      const raw = typeof body.fieldDocket === 'string' ? body.fieldDocket.trim() : '';
      if (raw.length > 40) {
        return NextResponse.json({ error: 'The field docket number is too long.' }, { status: 400 });
      }
      values.push(raw || null);
      sets.push(`field_docket_number = $${values.length}`);
    }
    if ('weighbridgeWeight' in body) {
      const raw = typeof body.weighbridgeWeight === 'string' ? body.weighbridgeWeight.trim() : '';
      if (raw !== '' && (!/^\d+(\.\d+)?$/.test(raw) || raw.length > 20)) {
        return NextResponse.json({ error: 'Enter the weighbridge weight as a number.' }, { status: 400 });
      }
      values.push(raw || null);
      sets.push(`weighbridge_weight = $${values.length}`);
    }
    if (body.clearPhoto === true) {
      sets.push('weighbridge_photo = NULL');
    } else if ('photo' in body) {
      const photo = typeof body.photo === 'string' ? body.photo.replace(/^data:[^,]*,/, '').replace(/\s/g, '') : '';
      const problem = savedPhotoError(photo);
      if (problem) return NextResponse.json({ error: problem }, { status: 400 });
      values.push(photo);
      sets.push(`weighbridge_photo = $${values.length}`);
    }
    if (sets.length === 0) return NextResponse.json({ error: 'Nothing to save.' }, { status: 400 });

    const rows = await query<DriverJob>(
      `UPDATE tbl_driver_jobs SET ${sets.join(', ')} WHERE id = $1 AND step_5_click IS NULL RETURNING ${DRIVER_JOB_COLUMNS}`,
      values,
    );
    const row = rows[0];
    if (!row) return NextResponse.json({ error: 'End job is already saved.' }, { status: 409 });
    return NextResponse.json({ row });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
