import { execute, query } from '@/lib/db';
import { ensureDriverUserSchema } from '@/lib/ensure-driver-user';
import { nzWallStamp } from '@/lib/nz-wall-stamp';

const HISTORY_LIMIT = 500;

/** Stores this sign-in and keeps the truck's latest login time. The clock is the New Zealand wall time, stored as given. */
export async function recordDriverLogin(userid: string, truckId: string): Promise<void> {
  await ensureDriverUserSchema();
  const at = nzWallStamp();
  await execute(
    `INSERT INTO tbl_driver_logins (userid, truck_id, logged_at)
     VALUES ($1, $2, CAST($3 AS timestamp without time zone))`,
    [userid, truckId, at],
  );
  await execute(
    `UPDATE tbl_users
     SET last_login = CAST($2 AS timestamp without time zone)
     WHERE userid::text = $1`,
    [userid, at],
  );
}

/** Newest sign-ins first. Times are the stored clock, not shifted. */
export async function listDriverLogins(userid: string): Promise<{ truckId: string; logins: string[]; truncated: boolean }> {
  await ensureDriverUserSchema();
  const id = userid.trim();
  const trucks = await query<{ email: string | null }>(
    `SELECT email
     FROM tbl_users
     WHERE userid::text = $1
       AND LOWER(btrim(COALESCE(user_type, ''))) = 'driver'`,
    [id],
  );
  const truck = trucks[0];
  if (!truck) throw new Error('Truck not found');
  const rows = await query<{ logged_at: string | null }>(
    `SELECT to_char(logged_at, 'YYYY-MM-DD HH24:MI:SS') AS logged_at
     FROM tbl_driver_logins
     WHERE userid = $1
     ORDER BY logged_at DESC, id DESC
     LIMIT $2`,
    [id, HISTORY_LIMIT],
  );
  const logins = rows.map((row) => row.logged_at?.trim() || '').filter(Boolean);
  return {
    truckId: (truck.email ?? '').trim(),
    logins,
    truncated: logins.length >= HISTORY_LIMIT,
  };
}

/** Drops the stored sign-ins when the truck login itself is removed. */
export async function deleteDriverLogins(userid: string): Promise<void> {
  await ensureDriverUserSchema();
  const id = userid.trim();
  if (!id) return;
  await execute(`DELETE FROM tbl_driver_logins WHERE userid = $1`, [id]);
}
