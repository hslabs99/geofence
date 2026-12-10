import { execute, query } from '@/lib/db';
import { ensureDriverUserSchema } from '@/lib/ensure-driver-user';
import type { DriverJob } from '@/lib/driver-jobs';

export type TruckPlates = {
  truckRego: string;
  trailerRego: string;
};

/** Drop feed placeholders that are not a registration. */
export function cleanPlate(value: unknown): string {
  const text = typeof value === 'string' ? value.trim() : '';
  const lower = text.toLowerCase();
  if (!text) return '';
  if (
    lower === 'no trailer required' ||
    lower === 'n/a' ||
    lower === 'na' ||
    lower === 'none' ||
    lower === 'nil' ||
    lower === '-'
  ) {
    return '';
  }
  return text;
}

function truckUserSql(): string {
  return `SELECT userid, truck_rego, trailer_rego
     FROM tbl_users
     WHERE LOWER(btrim(COALESCE(user_type, ''))) = 'driver'
       AND (
         ($1 <> '' AND (
           LOWER(btrim(email)) = LOWER(btrim($1))
           OR LOWER(btrim(COALESCE(firstname, ''))) = LOWER(btrim($1))
         ))
         OR ($2 <> '' AND btrim(COALESCE(imei, '')) = btrim($2))
       )
     ORDER BY
       CASE
         WHEN $1 <> '' AND LOWER(btrim(email)) = LOWER(btrim($1)) THEN 0
         WHEN $1 <> '' AND LOWER(btrim(COALESCE(firstname, ''))) = LOWER(btrim($1)) THEN 1
         ELSE 2
       END,
       userid
     LIMIT 1`;
}

async function truckUserRow(
  truckId: string | null | undefined,
  imei?: string | null,
): Promise<{ truck_rego: string | null; trailer_rego: string | null } | null> {
  const id = truckId?.trim() ?? '';
  const device = imei?.trim() ?? '';
  if (!id && !device) return null;
  await ensureDriverUserSchema();
  const rows = await query<{ truck_rego: string | null; trailer_rego: string | null }>(truckUserSql(), [id, device]);
  return rows[0] ?? null;
}

function platesFrom(row: { truck_rego: string | null; trailer_rego: string | null } | null): TruckPlates {
  if (!row) return { truckRego: '', trailerRego: '' };
  return { truckRego: cleanPlate(row.truck_rego), trailerRego: cleanPlate(row.trailer_rego) };
}

/**
 * Registrations held for this truck. The truck login is the email or the first name.
 * The device IMEI is the same truck when the job's truck ID is the device name.
 * Empty when that truck has not been given a registration yet.
 */
export async function platesForTruckLogin(
  truckId: string | null | undefined,
  imei?: string | null,
): Promise<TruckPlates> {
  return platesFrom(await truckUserRow(truckId, imei));
}

/**
 * Plates to show at step 0. The signed-in truck comes first, because the job's truck ID
 * is often the device name and that device can belong to a different login.
 * The driver can still change them on the job.
 */
export async function platesToConfirm(job: DriverJob, login?: string | null): Promise<TruckPlates> {
  const signedIn = login?.trim() ? await truckUserRow(login, null) : null;
  if (signedIn) return platesFrom(signedIn);
  return platesForTruckLogin(job.truck_id, job.imei);
}

export async function truckLoginFound(login: string | null | undefined): Promise<boolean> {
  if (!login?.trim()) return false;
  return (await truckUserRow(login, null)) != null;
}

/** Keep the truck page in step with the plates confirmed on a job, so the next job starts from them. */
export async function savePlatesForTruckLogin(
  truckId: string | null | undefined,
  plates: TruckPlates,
  imei?: string | null,
): Promise<void> {
  const id = truckId?.trim() ?? '';
  const device = imei?.trim() ?? '';
  const truckRego = cleanPlate(plates.truckRego).slice(0, 20);
  if ((!id && !device) || !truckRego) return;
  const trailerRego = cleanPlate(plates.trailerRego).slice(0, 20);
  await ensureDriverUserSchema();
  await execute(
    `UPDATE tbl_users
     SET truck_rego = $3,
         trailer_rego = NULLIF($4, '')
     WHERE userid = (
       SELECT userid FROM (${truckUserSql()}) AS truck
     )`,
    [id, device, truckRego, trailerRego],
  );
}
