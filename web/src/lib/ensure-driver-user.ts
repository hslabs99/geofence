import bcrypt from 'bcryptjs';
import { execute, query } from '@/lib/db';

let driverUserEnsured = false;

/**
 * Adds the truck registration columns and seeds driver Mike / 123456 once if that login does not exist.
 * Safe to call repeatedly.
 */
export async function ensureDriverUserSchema(): Promise<void> {
  await execute(`
    CREATE TABLE IF NOT EXISTS tbl_driver_logins (
      id         serial PRIMARY KEY,
      userid     text NOT NULL,
      truck_id   text NOT NULL,
      logged_at  timestamp without time zone NOT NULL
    )`);
  await execute(`
    CREATE INDEX IF NOT EXISTS idx_tbl_driver_logins_userid_logged_at
      ON tbl_driver_logins (userid, logged_at DESC)`);
  if (driverUserEnsured) return;

  await execute(`ALTER TABLE tbl_users ADD COLUMN IF NOT EXISTS truck_rego text`);
  await execute(`ALTER TABLE tbl_users ADD COLUMN IF NOT EXISTS trailer_rego text`);
  await execute(`ALTER TABLE tbl_users ADD COLUMN IF NOT EXISTS imei text`);
  await execute(`ALTER TABLE tbl_users ADD COLUMN IF NOT EXISTS login_password text`);
  await execute(`ALTER TABLE tbl_users ADD COLUMN IF NOT EXISTS last_login timestamp without time zone`);

  const unread = await query<{ userid: string; password: string }>(
    `SELECT userid::text AS userid, password
     FROM tbl_users
     WHERE LOWER(btrim(COALESCE(user_type, ''))) = 'driver'
       AND (login_password IS NULL OR btrim(login_password) = '')
       AND password IS NOT NULL
       AND btrim(password) <> ''`,
  );
  for (const row of unread) {
    const stored = row.password ?? '';
    const isDefault = stored === '123456' || (await bcrypt.compare('123456', stored).catch(() => false));
    if (!isDefault) continue;
    await execute(`UPDATE tbl_users SET login_password = '123456' WHERE userid::text = $1`, [row.userid]);
  }

  const existing = await query<{ userid: string }>(
    `SELECT userid
     FROM tbl_users
     WHERE LOWER(TRIM(email)) = 'mike'
        OR (
          LOWER(TRIM(COALESCE(user_type, ''))) = 'driver'
          AND LOWER(TRIM(COALESCE(firstname, ''))) = 'mike'
        )
     LIMIT 1`,
  );

  if (existing.length === 0) {
    const hashed = await bcrypt.hash('123456', 10);
    await execute(
      `INSERT INTO tbl_users (email, password, login_password, firstname, user_type, truck_rego)
       VALUES ($1, $2, '123456', $3, 'Driver', NULL)`,
      ['mike', hashed, 'Mike'],
    );
  }

  driverUserEnsured = true;
}
