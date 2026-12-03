import { execute, query } from '@/lib/db';
import { loadCurrentLocationSettings } from '@/lib/current-location-poll';
import { fillCurrentLocationGpsTimeNz } from '@/lib/ensure-current-locations-schema';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';
import { fenceGpsAtClick, type GateFenceKind, type MetersFix } from '@/lib/driver-jobs';
import { positionTimeForStorage } from '@/lib/verbatim-time';

type Candidate = {
  id: number;
  imei: string;
  truck: string;
  step_1_click: string | null;
  step_2_click: string | null;
  step_3_click: string | null;
  step_4_click: string | null;
  step_5_click: string | null;
  step_2_fence: string | null;
  step_3_fence: string | null;
  step_4_fence: string | null;
  step_2_gps_done: boolean | null;
  step_3_gps_done: boolean | null;
  step_4_gps_done: boolean | null;
  vineyard_fence: string;
  winery_fence: string;
};

type PointRow = {
  id: number;
  gpstime_nz: string | null;
  vineyard_meters: number | null;
  winery_meters: number | null;
};

function textOf(value: string | null | undefined): string {
  return value?.trim() ?? '';
}

function fenceKind(value: string | null): GateFenceKind | null {
  if (value === 'hard' || value === 'soft' || value === 'manual') return value;
  return null;
}

function metersOf(value: unknown): number | null {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? Math.round(n) : null;
}

/**
 * Store the soft and hard GPS clocks for fence taps that do not have them yet.
 * Arrival uses the entry nearest the button. Departure uses the last inside sample nearest the button.
 * gpstime itself is not rewritten.
 */
export async function fillGateGpsTimes(onlyJobId?: number): Promise<void> {
  await ensureTblDriverJobsSchema();
  await fillCurrentLocationGpsTimeNz();
  await fillManualAway(onlyJobId);
  const limit = (await loadCurrentLocationSettings()).confirmAwayMeters;
  const jobs = await query<Candidate>(
    `SELECT id,
            btrim(coalesce(imei, '')) AS imei,
            btrim(coalesce(truck_id, '')) AS truck,
            to_char(step_1_click, 'YYYY-MM-DD HH24:MI:SS') AS step_1_click,
            to_char(step_2_click, 'YYYY-MM-DD HH24:MI:SS') AS step_2_click,
            to_char(step_3_click, 'YYYY-MM-DD HH24:MI:SS') AS step_3_click,
            to_char(step_4_click, 'YYYY-MM-DD HH24:MI:SS') AS step_4_click,
            to_char(step_5_click, 'YYYY-MM-DD HH24:MI:SS') AS step_5_click,
            step_2_fence,
            step_3_fence,
            step_4_fence,
            step_2_gps_done,
            step_3_gps_done,
            step_4_gps_done,
            btrim(coalesce(nullif(btrim(coalesce(vineyard_geo_fence, '')), ''), vineyard_name, '')) AS vineyard_fence,
            btrim(coalesce(nullif(btrim(coalesce(winery_geo_fence, '')), ''), winery_name, '')) AS winery_fence
     FROM tbl_driver_jobs
     WHERE (
       (step_2_click IS NOT NULL AND step_2_fence IN ('hard', 'soft') AND step_2_gps_done IS NOT TRUE)
       OR (step_3_click IS NOT NULL AND step_3_fence IN ('hard', 'soft') AND step_3_gps_done IS NOT TRUE)
       OR (step_4_click IS NOT NULL AND step_4_fence IN ('hard', 'soft') AND step_4_gps_done IS NOT TRUE)
     )
       AND ($1::int IS NULL OR id = $1)`,
    [onlyJobId ?? null],
  );
  if (jobs.length > 0) {
  const tracks = await loadTracks(jobs);
  for (const job of jobs) {
    const points = tracks.get(Number(job.id)) ?? [];
    const vineyard = points.map((point) => ({ at: point.at, meters: point.vineyardMeters }));
    const winery = points.map((point) => ({ at: point.at, meters: point.wineryMeters }));
    const step2 = pending(job, 2)
      ? fenceGpsAtClick(vineyard, limit, textOf(job.step_2_click), 'enter')
      : null;
    const step3 = pending(job, 3)
      ? fenceGpsAtClick(vineyard, limit, textOf(job.step_3_click), 'leave')
      : null;
    const step4 = pending(job, 4)
      ? fenceGpsAtClick(winery, limit, textOf(job.step_4_click), 'enter')
      : null;
    await execute(
      `UPDATE tbl_driver_jobs
       SET step_2_soft_gps = CASE WHEN $2::boolean THEN CAST($3 AS timestamp without time zone) ELSE step_2_soft_gps END,
           step_2_hard_gps = CASE WHEN $2::boolean THEN CAST($4 AS timestamp without time zone) ELSE step_2_hard_gps END,
           step_2_gps_done = CASE WHEN $2::boolean THEN $5 ELSE step_2_gps_done END,
           step_3_soft_gps = CASE WHEN $6::boolean THEN CAST($7 AS timestamp without time zone) ELSE step_3_soft_gps END,
           step_3_hard_gps = CASE WHEN $6::boolean THEN CAST($8 AS timestamp without time zone) ELSE step_3_hard_gps END,
           step_3_gps_done = CASE WHEN $6::boolean THEN $9 ELSE step_3_gps_done END,
           step_4_soft_gps = CASE WHEN $10::boolean THEN CAST($11 AS timestamp without time zone) ELSE step_4_soft_gps END,
           step_4_hard_gps = CASE WHEN $10::boolean THEN CAST($12 AS timestamp without time zone) ELSE step_4_hard_gps END,
           step_4_gps_done = CASE WHEN $10::boolean THEN $13 ELSE step_4_gps_done END
       WHERE id = $1`,
      [
        job.id,
        step2 != null,
        step2?.softAt ?? null,
        step2?.hardAt ?? null,
        step2 != null && arrivalDone(points.length, job.step_5_click),
        step3 != null,
        step3?.softAt ?? null,
        step3?.hardAt ?? null,
        step3 != null && departureDone(job, step3, points.length),
        step4 != null,
        step4?.softAt ?? null,
        step4?.hardAt ?? null,
        step4 != null && arrivalDone(points.length, job.step_5_click),
      ],
    );
  }
  }
  await fillWineryHardLeave(onlyJobId);
}

/**
 * First completed hard-fence leave after the winery arrival.
 * The stamp is the last fix still inside the polygon. Empty, and still waiting, while the truck is inside.
 * A later visit does not replace this leave.
 */
function firstHardLeave(fixes: MetersFix[]): { at: string | null; waiting: boolean } {
  let saw = false;
  let inside = false;
  let lastInside: string | null = null;
  for (const fix of fixes) {
    if (fix.meters == null || !fix.at) continue;
    saw = true;
    if (fix.meters === 0) {
      inside = true;
      lastInside = fix.at;
      continue;
    }
    if (inside && lastInside) return { at: lastInside, waiting: false };
  }
  if (!saw || inside) return { at: null, waiting: true };
  return { at: null, waiting: false };
}

/**
 * Store the winery hard-fence leave for an ended job.
 * The End job tap stays as the driver set it. This leave can be later, once the truck is outside.
 * gpstime itself is not rewritten.
 */
async function fillWineryHardLeave(onlyJobId?: number): Promise<void> {
  const jobs = await query<{
    id: number;
    imei: string;
    truck: string;
    since_at: string | null;
    winery_fence: string;
  }>(
    `SELECT id,
            btrim(coalesce(imei, '')) AS imei,
            btrim(coalesce(truck_id, '')) AS truck,
            to_char(COALESCE(step_4_click, step_3_click, step_5_click), 'YYYY-MM-DD HH24:MI:SS') AS since_at,
            btrim(coalesce(nullif(btrim(coalesce(winery_geo_fence, '')), ''), winery_name, '')) AS winery_fence
     FROM tbl_driver_jobs
     WHERE step_5_click IS NOT NULL
       AND step_5_hard_done IS NOT TRUE
       AND ($1::int IS NULL OR id = $1)`,
    [onlyJobId ?? null],
  );
  const pending = jobs.filter((job) => textOf(job.since_at) && textOf(job.winery_fence) && (textOf(job.imei) || textOf(job.truck)));
  for (const job of jobs) {
    if (pending.some((row) => row.id === job.id)) continue;
    await execute(
      `UPDATE tbl_driver_jobs SET step_5_hard_done = TRUE WHERE id = $1 AND step_5_hard_done IS NOT TRUE`,
      [job.id],
    );
  }
  if (pending.length === 0) return;
  const rows = await query<{ id: number; gpstime_nz: string | null; meters: number | null }>(
    `SELECT j.id,
            c.gpstime_nz,
            round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(
                split_part(c.coordinates, ',', 2)::float8,
                split_part(c.coordinates, ',', 1)::float8
              ), 4326)::geography
            )))::int AS meters
     FROM unnest($1::int[], $2::text[], $3::text[], $4::text[], $5::text[])
       AS j(id, imei, truck, since_at, winery_fence)
     CROSS JOIN LATERAL (
       SELECT id,
              to_char(gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz,
              coordinates
       FROM tbl_current_locations c
       WHERE c.gpstime_nz IS NOT NULL
         AND c.coordinates ~ '^-?[0-9]+(\\.[0-9]+)?,-?[0-9]+(\\.[0-9]+)?$'
         AND (
           (j.imei <> '' AND btrim(c.imei) = j.imei)
           OR (j.truck <> '' AND lower(btrim(c.truck_id)) = lower(btrim(j.truck)))
         )
         AND c.gpstime_nz >= j.since_at::timestamp
       ORDER BY c.gpstime_nz ASC, c.id ASC
       LIMIT 2000
     ) c
     JOIN tbl_geofences g
       ON g.geom IS NOT NULL
      AND j.winery_fence <> ''
      AND lower(btrim(g.fence_name)) = lower(btrim(j.winery_fence))
     GROUP BY j.id, c.id, c.gpstime_nz
     ORDER BY j.id, c.gpstime_nz ASC`,
    [
      pending.map((job) => job.id),
      pending.map((job) => textOf(job.imei)),
      pending.map((job) => textOf(job.truck)),
      pending.map((job) => textOf(job.since_at)),
      pending.map((job) => textOf(job.winery_fence)),
    ],
  );
  const byJob = new Map<number, MetersFix[]>();
  for (const row of rows) {
    const id = Number(row.id);
    const at = row.gpstime_nz?.trim() || '';
    if (!at) continue;
    const list = byJob.get(id) ?? [];
    list.push({ at, meters: metersOf(row.meters) });
    byJob.set(id, list);
  }
  for (const job of pending) {
    const leave = firstHardLeave(byJob.get(Number(job.id)) ?? []);
    if (leave.waiting) continue;
    const stamp = leave.at ? positionTimeForStorage(leave.at) : '';
    await execute(
      `UPDATE tbl_driver_jobs
       SET step_5_hard_gps = COALESCE(step_5_hard_gps, CAST(NULLIF($2, '') AS timestamp without time zone)),
           step_5_hard_done = TRUE
       WHERE id = $1
         AND step_5_hard_done IS NOT TRUE`,
      [job.id, stamp],
    );
  }
}

function pending(job: Candidate, step: 2 | 3 | 4): boolean {
  const click = step === 2 ? job.step_2_click : step === 3 ? job.step_3_click : job.step_4_click;
  const kind = fenceKind(step === 2 ? job.step_2_fence : step === 3 ? job.step_3_fence : job.step_4_fence);
  const done = step === 2 ? job.step_2_gps_done : step === 3 ? job.step_3_gps_done : job.step_4_gps_done;
  return Boolean(textOf(click)) && (kind === 'hard' || kind === 'soft') && done !== true;
}

function arrivalDone(pointCount: number, step5: string | null): boolean {
  return pointCount > 0 || Boolean(textOf(step5));
}

function departureDone(
  job: Candidate,
  gps: { softAt: string | null; hardAt: string | null },
  pointCount: number,
): boolean {
  const kind = fenceKind(job.step_3_fence);
  const found = kind === 'hard' ? gps.hardAt : gps.softAt;
  if (found) return true;
  if (textOf(job.step_4_click) || textOf(job.step_5_click)) return true;
  return pointCount === 0;
}

async function loadTracks(jobs: Candidate[]): Promise<Map<number, Array<MetersFix & { vineyardMeters: number | null; wineryMeters: number | null }>>> {
  const tracks = new Map<number, Array<MetersFix & { vineyardMeters: number | null; wineryMeters: number | null }>>();
  const rows = await query<PointRow>(
    `SELECT j.id,
            c.gpstime_nz,
            round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(
                split_part(c.coordinates, ',', 2)::float8,
                split_part(c.coordinates, ',', 1)::float8
              ), 4326)::geography
            )) FILTER (
              WHERE j.vineyard_fence <> ''
                AND lower(btrim(g.fence_name)) = lower(btrim(j.vineyard_fence))
            ))::int AS vineyard_meters,
            round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(
                split_part(c.coordinates, ',', 2)::float8,
                split_part(c.coordinates, ',', 1)::float8
              ), 4326)::geography
            )) FILTER (
              WHERE j.winery_fence <> ''
                AND lower(btrim(g.fence_name)) = lower(btrim(j.winery_fence))
            ))::int AS winery_meters
     FROM unnest($1::int[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[])
       AS j(id, imei, truck, since_at, until_at, vineyard_fence, winery_fence)
     CROSS JOIN LATERAL (
       SELECT id,
              to_char(gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz,
              coordinates
       FROM tbl_current_locations c
       WHERE c.gpstime_nz IS NOT NULL
         AND c.coordinates ~ '^-?[0-9]+(\\.[0-9]+)?,-?[0-9]+(\\.[0-9]+)?$'
         AND (
           (j.imei <> '' AND btrim(c.imei) = j.imei)
           OR (j.truck <> '' AND lower(btrim(c.truck_id)) = lower(btrim(j.truck)))
         )
         AND (j.since_at = '' OR c.gpstime_nz >= j.since_at::timestamp)
         AND (j.until_at = '' OR c.gpstime_nz <= j.until_at::timestamp)
       ORDER BY c.gpstime_nz DESC, c.id DESC
       LIMIT 500
     ) c
     JOIN tbl_geofences g
       ON g.geom IS NOT NULL
      AND (
        (j.vineyard_fence <> '' AND lower(btrim(g.fence_name)) = lower(btrim(j.vineyard_fence)))
        OR (j.winery_fence <> '' AND lower(btrim(g.fence_name)) = lower(btrim(j.winery_fence)))
      )
     GROUP BY j.id, c.id, c.gpstime_nz
     ORDER BY j.id, c.gpstime_nz ASC`,
    [
      jobs.map((job) => job.id),
      jobs.map((job) => textOf(job.imei)),
      jobs.map((job) => textOf(job.truck)),
      jobs.map((job) => textOf(job.step_1_click) || textOf(job.step_2_click)),
      jobs.map((job) => textOf(job.step_5_click)),
      jobs.map((job) => textOf(job.vineyard_fence)),
      jobs.map((job) => textOf(job.winery_fence)),
    ],
  );
  for (const row of rows) {
    const id = Number(row.id);
    const list = tracks.get(id) ?? [];
    const at = row.gpstime_nz?.trim() || '';
    if (!at) continue;
    list.push({
      at,
      meters: null,
      vineyardMeters: metersOf(row.vineyard_meters),
      wineryMeters: metersOf(row.winery_meters),
    });
    tracks.set(id, list);
  }
  return tracks;
}

type ManualAwayRow = {
  id: number;
  imei: string;
  truck: string;
  step_5_click: string | null;
  step_1_click: string | null;
  step_1_fence: string | null;
  step_1_away_done: boolean | null;
  step_2_click: string | null;
  step_2_fence: string | null;
  step_2_away_done: boolean | null;
  step_3_click: string | null;
  step_3_fence: string | null;
  step_3_away_done: boolean | null;
  step_4_click: string | null;
  step_4_fence: string | null;
  step_4_away_done: boolean | null;
  vineyard_fence: string;
  winery_fence: string;
};

const AWAY_COLUMN = {
  1: { gps: 'step_1_away_gps', meters: 'step_1_away_meters', done: 'step_1_away_done' },
  2: { gps: 'step_2_away_gps', meters: 'step_2_away_meters', done: 'step_2_away_done' },
  3: { gps: 'step_3_away_gps', meters: 'step_3_away_meters', done: 'step_3_away_done' },
  4: { gps: 'step_4_away_gps', meters: 'step_4_away_meters', done: 'step_4_away_done' },
} as const;

/**
 * Freeze the last GPS fix at or before a manual tap, and its metres to the target fence.
 * A later ping on the same truck does not move this snapshot.
 * gpstime itself is not rewritten.
 */
export async function fillManualAway(onlyJobId?: number): Promise<void> {
  await ensureTblDriverJobsSchema();
  const jobs = await query<ManualAwayRow>(
    `SELECT id,
            btrim(coalesce(imei, '')) AS imei,
            btrim(coalesce(truck_id, '')) AS truck,
            to_char(step_5_click, 'YYYY-MM-DD HH24:MI:SS') AS step_5_click,
            to_char(step_1_click, 'YYYY-MM-DD HH24:MI:SS') AS step_1_click,
            step_1_fence,
            step_1_away_done,
            to_char(step_2_click, 'YYYY-MM-DD HH24:MI:SS') AS step_2_click,
            step_2_fence,
            step_2_away_done,
            to_char(step_3_click, 'YYYY-MM-DD HH24:MI:SS') AS step_3_click,
            step_3_fence,
            step_3_away_done,
            to_char(step_4_click, 'YYYY-MM-DD HH24:MI:SS') AS step_4_click,
            step_4_fence,
            step_4_away_done,
            btrim(coalesce(nullif(btrim(coalesce(vineyard_geo_fence, '')), ''), vineyard_name, '')) AS vineyard_fence,
            btrim(coalesce(nullif(btrim(coalesce(winery_geo_fence, '')), ''), winery_name, '')) AS winery_fence
     FROM tbl_driver_jobs
     WHERE (
       (step_1_click IS NOT NULL AND step_1_fence = 'manual' AND step_1_away_done IS NOT TRUE)
       OR (step_2_click IS NOT NULL AND step_2_fence = 'manual' AND step_2_away_done IS NOT TRUE)
       OR (step_3_click IS NOT NULL AND step_3_fence = 'manual' AND step_3_away_done IS NOT TRUE)
       OR (step_4_click IS NOT NULL AND step_4_fence = 'manual' AND step_4_away_done IS NOT TRUE)
     )
       AND ($1::int IS NULL OR id = $1)`,
    [onlyJobId ?? null],
  );
  const needs: Array<{ id: number; step: 1 | 2 | 3 | 4; imei: string; truck: string; fence: string; clickAt: string; finished: boolean }> = [];
  for (const job of jobs) {
    const finished = Boolean(textOf(job.step_5_click));
    const steps = [1, 2, 3, 4] as const;
    for (const step of steps) {
      const click = step === 1 ? job.step_1_click : step === 2 ? job.step_2_click : step === 3 ? job.step_3_click : job.step_4_click;
      const fenceKindValue = step === 1 ? job.step_1_fence : step === 2 ? job.step_2_fence : step === 3 ? job.step_3_fence : job.step_4_fence;
      const done = step === 1 ? job.step_1_away_done : step === 2 ? job.step_2_away_done : step === 3 ? job.step_3_away_done : job.step_4_away_done;
      if (!textOf(click) || fenceKindValue !== 'manual' || done === true) continue;
      const fence = step === 2 || step === 3 ? textOf(job.vineyard_fence) : textOf(job.winery_fence);
      needs.push({ id: Number(job.id), step, imei: textOf(job.imei), truck: textOf(job.truck), fence, clickAt: textOf(click), finished });
    }
  }
  if (needs.length === 0) return;

  const found = await query<{ id: number; step: number; gpstime_nz: string | null; meters: number | null }>(
    `SELECT n.id,
            n.step,
            to_char(c.gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz,
            round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(
                split_part(c.coordinates, ',', 2)::float8,
                split_part(c.coordinates, ',', 1)::float8
              ), 4326)::geography
            )))::int AS meters
     FROM unnest($1::int[], $2::int[], $3::text[], $4::text[], $5::text[], $6::text[])
       AS n(id, step, imei, truck, fence, click_at)
     CROSS JOIN LATERAL (
       SELECT gpstime_nz, coordinates
       FROM tbl_current_locations c
       WHERE c.gpstime_nz IS NOT NULL
         AND c.coordinates ~ '^-?[0-9]+(\\.[0-9]+)?,-?[0-9]+(\\.[0-9]+)?$'
         AND c.gpstime_nz <= n.click_at::timestamp
         AND (
           (n.imei <> '' AND btrim(c.imei) = n.imei)
           OR (n.truck <> '' AND lower(btrim(c.truck_id)) = lower(btrim(n.truck)))
         )
       ORDER BY CASE
                  WHEN n.imei <> '' AND btrim(c.imei) = n.imei THEN 0
                  ELSE 1
                END,
                c.gpstime_nz DESC,
                c.id DESC
       LIMIT 1
     ) c
     LEFT JOIN tbl_geofences g
       ON g.geom IS NOT NULL
      AND n.fence <> ''
      AND lower(btrim(g.fence_name)) = lower(btrim(n.fence))
     GROUP BY n.id, n.step, c.gpstime_nz`,
    [
      needs.map((need) => need.id),
      needs.map((need) => need.step),
      needs.map((need) => need.imei),
      needs.map((need) => need.truck),
      needs.map((need) => need.fence),
      needs.map((need) => need.clickAt),
    ],
  );
  const byKey = new Map<string, { at: string | null; meters: number | null }>();
  for (const row of found) {
    byKey.set(`${Number(row.id)}:${Number(row.step)}`, {
      at: row.gpstime_nz?.trim() || null,
      meters: metersOf(row.meters),
    });
  }
  for (const need of needs) {
    const hit = byKey.get(`${need.id}:${need.step}`);
    const cols = AWAY_COLUMN[need.step];
    if (hit?.at) {
      await execute(
        `UPDATE tbl_driver_jobs
         SET ${cols.gps} = CAST($2 AS timestamp without time zone),
             ${cols.meters} = $3,
             ${cols.done} = TRUE
         WHERE id = $1`,
        [need.id, hit.at, hit.meters],
      );
      continue;
    }
    if (need.finished || (!need.imei && !need.truck)) {
      await execute(`UPDATE tbl_driver_jobs SET ${cols.done} = TRUE WHERE id = $1 AND ${cols.done} IS NOT TRUE`, [need.id]);
    }
  }
}
