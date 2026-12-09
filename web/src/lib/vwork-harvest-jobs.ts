import { execute, getClient, query } from '@/lib/db';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';

const SETTINGS_TYPE = 'VworkApiPoll';
const DEFAULT_SEASON = 2027;

export type VworkHarvestResult = {
  season: number;
  inserted: number;
  fieldsUpdated: number;
};

let schemaReady = false;

/** Clock digits from an API datetime. The offset is left off, so the stored clock is the one that arrived. */
function clockSql(column: string): string {
  const value = `btrim(coalesce(f.${column}, ''))`;
  const withSeconds = `'^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}'`;
  const minutes = `'^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}'`;
  return `CASE
    WHEN ${value} ~ ${withSeconds}
      THEN replace(substring(${value} from ${withSeconds}), 'T', ' ')::timestamp
    WHEN ${value} ~ ${minutes}
      THEN replace(substring(${value} from ${minutes}), 'T', ' ')::timestamp
    ELSE NULL
  END`;
}

function clip(column: string, length: number): string {
  return `NULLIF(left(btrim(f.${column}), ${length}), '')`;
}

/** Adds season and custom_fields. Rows already stored, with no season, are the 2026 season. */
export async function ensureVworkJobsHarvestSchema(): Promise<void> {
  if (schemaReady) return;
  await execute(`ALTER TABLE tbl_vworkjobs ADD COLUMN IF NOT EXISTS season integer`);
  await execute(`ALTER TABLE tbl_vworkjobs ADD COLUMN IF NOT EXISTS custom_fields text`);
  await execute(`UPDATE tbl_vworkjobs SET season = 2026 WHERE season IS NULL`);
  schemaReady = true;
}

/** Season written onto jobs copied out of the feed. Missing setting stays at 2027. */
export async function readJobSeason(): Promise<number> {
  const rows = await query<{ settingvalue: string | null }>(
    `SELECT settingvalue FROM tbl_settings WHERE type = $1 AND settingname = 'jobSeason' LIMIT 1`,
    [SETTINGS_TYPE],
  );
  const n = parseInt(rows[0]?.settingvalue ?? '', 10);
  if (!Number.isFinite(n)) return DEFAULT_SEASON;
  return Math.min(2100, Math.max(2000, n));
}

/**
 * Copies feed jobs that are not already in tbl_vworkjobs, tagged with the configured season.
 * A job already there keeps its season. Its custom_fields JSON is still brought across.
 */
export async function publishVworkFeedJobs(): Promise<VworkHarvestResult> {
  await ensureVworkJobsHarvestSchema();
  await ensureTblDriverJobsSchema();
  const season = await readJobSeason();
  const client = await getClient();
  try {
    await client.query('BEGIN');
    await client.query(`SET LOCAL timezone = 'UTC'`);
    const inserted = await client.query(
      `INSERT INTO tbl_vworkjobs (
         job_id, customer, template, worker, status, planned_start_time, planned_duration,
         actual_start_time, worker_duration_mins, proof_of_delivery, number_of_steps,
         pod_signed_by, pod_signed_at, asset_id, asset_name, customer_third_party_id,
         groups, create_date,
         step_1_name, step_1_completed_at, step_1_address,
         step_2_name, step_2_completed_at, step_2_address,
         step_3_name, step_3_completed_at, step_3_address,
         step_4_name, step_4_completed_at, step_4_address,
         step_5_name, step_5_completed_at, step_5_address,
         truck_id, truck_rego, trailer_rego, driver_name, vineyard_name,
         pickup_location_map, field_docket_number, delivery_winery, delivery_location_map,
         weighbridge_weight, driver_notes, comments, field_notes, contains_mog,
         number_of_loads, loadsize, custom_fields, season
       )
       SELECT
         left(btrim(f.job_id), 50),
         ${clip('customer', 100)},
         ${clip('template', 150)},
         ${clip('worker', 50)},
         ${clip('status', 50)},
         ${clockSql('planned_start_time')},
         ${clip('planned_duration', 50)},
         ${clockSql('actual_start_time')},
         ${clip('worker_duration_mins', 50)},
         ${clip('proof_of_delivery', 50)},
         ${clip('number_of_steps', 50)},
         ${clip('pod_signed_by', 50)},
         ${clip('pod_signed_at', 50)},
         ${clip('asset_id', 50)},
         ${clip('asset_name', 50)},
         ${clip('customer_third_party_id', 50)},
         ${clip('groups', 50)},
         ${clip('create_date', 50)},
         ${clip('step_1_name', 50)}, ${clockSql('step_1_completed_at')}, NULLIF(btrim(f.step_1_address), ''),
         ${clip('step_2_name', 50)}, ${clockSql('step_2_completed_at')}, NULLIF(btrim(f.step_2_address), ''),
         ${clip('step_3_name', 50)}, ${clockSql('step_3_completed_at')}, NULLIF(btrim(f.step_3_address), ''),
         ${clip('step_4_name', 50)}, ${clockSql('step_4_completed_at')}, NULLIF(btrim(f.step_4_address), ''),
         ${clip('step_5_name', 50)}, ${clockSql('step_5_completed_at')}, NULLIF(btrim(f.step_5_address), ''),
         ${clip('truck_id', 50)},
         ${clip('truck_rego', 50)},
         ${clip('trailer_rego', 50)},
         ${clip('driver_name', 50)},
         ${clip('vineyard_name', 100)},
         NULLIF(btrim(f.pickup_location_map), ''),
         ${clip('field_docket_number', 50)},
         ${clip('delivery_winery', 100)},
         NULLIF(btrim(f.delivery_location_map), ''),
         ${clip('weighbridge_weight', 50)},
         NULLIF(btrim(f.driver_notes), ''),
         ${clip('comments', 1000)},
         ${clip('field_notes', 1000)},
         ${clip('contains_mog', 50)},
         CASE WHEN btrim(coalesce(f.number_of_loads, '')) ~ '^[0-9]+$' THEN btrim(f.number_of_loads)::integer ELSE NULL END,
         CASE WHEN btrim(coalesce(f.loadsize, '')) ~ '^[0-9]+(\\.[0-9]+)?$' THEN btrim(f.loadsize)::numeric ELSE NULL END,
         NULLIF(btrim(f.custom_fields), ''),
         $1::integer
       FROM vwork_job_feed f
       WHERE NOT EXISTS (
         SELECT 1 FROM tbl_vworkjobs j WHERE j.job_id = left(btrim(f.job_id), 50)
       )
       ON CONFLICT (job_id) DO NOTHING`,
      [season],
    );
    const fields = await client.query(
      `UPDATE tbl_vworkjobs j
       SET custom_fields = NULLIF(btrim(f.custom_fields), '')
       FROM vwork_job_feed f
       WHERE j.job_id = left(btrim(f.job_id), 50)
         AND NULLIF(btrim(f.custom_fields), '') IS NOT NULL
         AND j.custom_fields IS DISTINCT FROM NULLIF(btrim(f.custom_fields), '')`,
    );
    await client.query(
      `UPDATE tbl_driver_jobs j
       SET custom_fields = NULLIF(btrim(f.custom_fields), '')
       FROM vwork_job_feed f
       WHERE j.job_id = f.job_id
         AND NULLIF(btrim(f.custom_fields), '') IS NOT NULL
         AND j.custom_fields IS DISTINCT FROM NULLIF(btrim(f.custom_fields), '')`,
    );
    await client.query('COMMIT');
    return {
      season,
      inserted: inserted.rowCount ?? 0,
      fieldsUpdated: fields.rowCount ?? 0,
    };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
}
