import bcrypt from 'bcryptjs';
import { execute, query } from '@/lib/db';
import { deleteDriverLogins } from '@/lib/driver-logins';
import { listDriverLookups, type DriverLookupRow } from '@/lib/driver-imei-sync';
import { ensureDriverUserSchema } from '@/lib/ensure-driver-user';
import { cleanPlate } from '@/lib/truck-plates';

export type DriverDirectoryResult = {
  rows: DriverLookupRow[];
  missing: number;
};

export type DriverWrite = {
  truckId?: string | null;
  password?: string | null;
  firstname?: string | null;
  surname?: string | null;
  phone?: string | null;
  customer?: string | null;
  truckRego?: string | null;
  trailerRego?: string | null;
};

const TRUCK_ID_MAX = 80;
const NAME_MAX = 80;
const PLATE_MAX = 20;

function clip(value: string | null | undefined, max: number): string {
  return (value ?? '').trim().slice(0, max);
}

function plateOrNull(value: string | null | undefined): string | null {
  const plate = cleanPlate(value);
  return plate ? plate.slice(0, PLATE_MAX) : null;
}

async function truckIdTaken(truckId: string, exceptUserId?: string): Promise<boolean> {
  const rows = await query<{ userid: string }>(
    `SELECT userid::text AS userid
     FROM tbl_users
     WHERE (
         LOWER(btrim(email)) = LOWER(btrim($1))
         OR LOWER(btrim(COALESCE(firstname, ''))) = LOWER(btrim($1))
       )
       AND ($2::text IS NULL OR userid::text <> $2)
     LIMIT 1`,
    [truckId, exceptUserId ?? null],
  );
  return rows.length > 0;
}

/** Adds a truck login. The truck ID is the sign-in and the TrackSolid device name. */
export async function createDriverTruck(input: DriverWrite): Promise<DriverDirectoryResult> {
  await ensureDriverUserSchema();
  const truckId = clip(input.truckId, TRUCK_ID_MAX);
  if (!truckId) throw new Error('Truck ID is required');
  const password = input.password ?? '';
  if (password.length < 6) throw new Error('Password is required, at least 6 characters');
  if (await truckIdTaken(truckId)) throw new Error('That truck ID is already in use');
  const firstname = clip(input.firstname, NAME_MAX) || truckId;
  const hashed = await bcrypt.hash(password, 10);
  await execute(
    `INSERT INTO tbl_users (email, password, login_password, firstname, surname, phone, user_type, customer, truck_rego, trailer_rego)
     VALUES ($1, $2, $3, $4, $5, $6, 'Driver', $7, $8, $9)`,
    [
      truckId,
      hashed,
      password,
      firstname,
      clip(input.surname, NAME_MAX) || null,
      clip(input.phone, 40) || null,
      clip(input.customer, 120) || null,
      plateOrNull(input.truckRego),
      plateOrNull(input.trailerRego),
    ],
  );
  return listDriverLookups();
}

/** Updates the truck row. The truck ID stays as it is, because jobs and TrackSolid use it. */
export async function updateDriverTruck(userid: string, input: DriverWrite): Promise<DriverDirectoryResult> {
  await ensureDriverUserSchema();
  const id = userid.trim();
  if (!id) throw new Error('Truck not found');
  const existing = await query<{ userid: string }>(
    `SELECT userid::text AS userid
     FROM tbl_users
     WHERE userid::text = $1
       AND LOWER(btrim(COALESCE(user_type, ''))) = 'driver'`,
    [id],
  );
  if (!existing[0]) throw new Error('Truck not found');
  const data: Record<string, string | null> = {
    firstname: clip(input.firstname, NAME_MAX) || null,
    surname: clip(input.surname, NAME_MAX) || null,
    phone: clip(input.phone, 40) || null,
    customer: clip(input.customer, 120) || null,
    truck_rego: plateOrNull(input.truckRego),
    trailer_rego: plateOrNull(input.trailerRego),
  };
  const password = input.password?.trim() ?? '';
  if (password) {
    if (password.length < 6) throw new Error('Password must be at least 6 characters');
    data.password = await bcrypt.hash(password, 10);
    data.login_password = password;
  }
  const keys = Object.keys(data);
  const setClause = keys.map((key, index) => `"${key}" = $${index + 1}`).join(', ');
  await execute(`UPDATE tbl_users SET ${setClause} WHERE userid::text = $${keys.length + 1}`, [...Object.values(data), id]);
  return listDriverLookups();
}

/** Removes a truck login. Jobs already queued keep the truck ID they were given. */
export async function deleteDriverTruck(userid: string): Promise<DriverDirectoryResult> {
  await ensureDriverUserSchema();
  const id = userid.trim();
  const removed = await execute(
    `DELETE FROM tbl_users
     WHERE userid::text = $1
       AND LOWER(btrim(COALESCE(user_type, ''))) = 'driver'`,
    [id],
  );
  if (removed === 0) throw new Error('Truck not found');
  await deleteDriverLogins(id);
  return listDriverLookups();
}
