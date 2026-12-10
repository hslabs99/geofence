import { execute, query } from '@/lib/db';
import type { DriverJob } from '@/lib/driver-jobs';
import { listVworkCustomFields, writeVworkCustomFields, type VworkCustomFieldWrite } from '@/lib/vwork-api';

function fieldKey(name: string): string {
  return name.toLowerCase().replace(/[^a-z0-9]/g, '');
}

/**
 * Writes step 0 back to the VWork job and onto tbl_vworkjobs.
 * The incoming driver name is the truck ID we matched the job on. The template also has
 * its own Truck ID field, which is not used to assign the job. That field is filled here
 * with the same truck ID, together with the truck registration and the trailer registration.
 * The registrations start from the truck record and may have been corrected on this job. The typed name is the person on this job.
 */
export async function publishConfirmedJobIdentity(job: DriverJob): Promise<{ sent: boolean; error?: string }> {
  const truckId = (job.truck_id ?? '').trim();
  const truck = (job.truck_rego ?? '').trim();
  const trailer = (job.trailer_rego ?? '').trim() || 'NA';
  const name = (job.confirmed_driver ?? '').trim();
  const linked = await query<{ vwork_job_id: string | null }>(
    `SELECT NULLIF(btrim(vwork_job_id), '') AS vwork_job_id FROM tbl_driver_jobs WHERE id = $1`,
    [job.id],
  );
  const vworkJobId = linked[0]?.vwork_job_id?.trim() ?? '';
  const ids = [vworkJobId, job.job_id ?? '']
    .map((value) => value.trim().slice(0, 50))
    .filter((value, index, all) => value !== '' && all.indexOf(value) === index);
  if (ids.length > 0) {
    await execute(
      `UPDATE tbl_vworkjobs
       SET truck_id = COALESCE(NULLIF(left($2, 50), ''), truck_id),
           truck_rego = NULLIF(left($3, 20), ''),
           trailer_rego = NULLIF(left($4, 20), ''),
           driver_name = NULLIF(left($5, 50), '')
       WHERE btrim(job_id::text) = ANY($1::text[])`,
      [ids, truckId, truck, trailer, name],
    );
  }

  if (!vworkJobId) return { sent: true };
  try {
    const fields = await listVworkCustomFields(job.vwork_account ?? '', vworkJobId);
    const values: Record<string, string> = { truckrego: truck, trailerrego: trailer, drivername: name };
    if (truckId) values.truckid = truckId;
    const writes: VworkCustomFieldWrite[] = [];
    for (const field of fields) {
      const value = values[fieldKey(field.name)];
      if (value == null || field.type === 'image') continue;
      writes.push({ name: field.name, type: field.type || 'text', value, pickListId: field.pickListId });
    }
    if (writes.length === 0) return { sent: true };
    await writeVworkCustomFields({ account: job.vwork_account ?? '', vworkJobId, fields: writes });
    return { sent: true };
  } catch (err) {
    return { sent: false, error: err instanceof Error ? err.message : String(err) };
  }
}
