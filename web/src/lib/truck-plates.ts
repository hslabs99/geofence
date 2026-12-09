import { query } from '@/lib/db';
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

/**
 * Registrations held for this truck ID. The truck login is the email or the first name.
 * Empty when that truck has not been given a registration yet.
 */
export async function platesForTruckLogin(truckId: string | null | undefined): Promise<TruckPlates> {
  const id = truckId?.trim() ?? '';
  if (!id) return { truckRego: '', trailerRego: '' };
  await ensureDriverUserSchema();
  const rows = await query<{ truck_rego: string | null; trailer_rego: string | null }>(
    `SELECT truck_rego, trailer_rego
     FROM tbl_users
     WHERE LOWER(btrim(COALESCE(user_type, ''))) = 'driver'
       AND (
         LOWER(btrim(email)) = LOWER(btrim($1))
         OR LOWER(btrim(COALESCE(firstname, ''))) = LOWER(btrim($1))
       )
     ORDER BY CASE WHEN LOWER(btrim(email)) = LOWER(btrim($1)) THEN 0 ELSE 1 END, userid
     LIMIT 1`,
    [id],
  );
  const row = rows[0];
  if (!row) return { truckRego: '', trailerRego: '' };
  return { truckRego: cleanPlate(row.truck_rego), trailerRego: cleanPlate(row.trailer_rego) };
}

/** Plates to show at step 0. They come from the truck record, not from the job or from VWork. */
export async function platesToConfirm(job: DriverJob): Promise<TruckPlates> {
  return platesForTruckLogin(job.truck_id);
}
