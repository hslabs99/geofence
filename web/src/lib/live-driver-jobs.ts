import { query } from '@/lib/db';
import { loadCaptureIndex, resolveCaptureKeys } from '@/lib/driver-additional-questions';
import { ensureDriverDiversionsSchema } from '@/lib/driver-diversions';
import { ensureCurrentLocationsSchema, fillCurrentLocationGpsTimeNz } from '@/lib/ensure-current-locations-schema';
import { ensureTblDriverJobsSchema } from '@/lib/ensure-tbl-driver-jobs-schema';
import { driverLocationSchedule, loadCurrentLocationSettings } from '@/lib/current-location-poll';
import { fenceProximity, gpsGhostFromFixes, loadDepartureFixes, vineyardDeparture, wineryFinish, type GpsGhost } from '@/lib/gate-proximity';
import { completedGateCount, DRIVER_JOB_COLUMNS, type DriverJob, type GateFenceKind } from '@/lib/driver-jobs';
import type { JourneyCaptureKey } from '@/lib/journey-capture';
import { fillGateGpsTimes } from '@/lib/fill-gate-gps';

export type LivePlace = {
  vineyardMeters: number | null;
  vineyardInside: boolean;
  wineryMeters: number | null;
  wineryInside: boolean;
  /**
   * Last GPS clock received for this truck, verbatim.
   * A finished job stops at step 5, so a later ping on the same truck is not used.
   */
  gpstimeNz: string | null;
  /** Stored poll clock, verbatim. */
  fetchedAt: string | null;
  /** Latest fix, same order as the stored coordinates string. */
  lat: number | null;
  lng: number | null;
  /** Metres from the GPS fix at job start to the vineyard fence. Empty before the job starts. */
  outMeters: number | null;
  /** Shortest metres between the vineyard fence and the winery fence. */
  backMeters: number | null;
  /** Next checkpoint the driver can tap. Step 5 is the prompt to end the job after leaving the winery. */
  checkpointStep: 2 | 3 | 4 | 5 | null;
  /** Same yellow/red marker as the driver button. Yellow is soft, red is hard. */
  checkpointAlert: 'yellow' | 'red' | null;
  /** GPS time of a vineyard exit. Empty when the red mark is only a reminder to tap. */
  checkpointCrossedAt: string | null;
  /** Gate 3 red because the truck is heading to the winery without a fence exit. */
  checkpointRemind: boolean;
  /** GPS place on the live board. Driver taps do not move it. */
  ghost: GpsGhost;
};

export type LiveDiversion = {
  typeName: string;
  note: string | null;
  expectedDuration: string | null;
  startedAt: string;
};

export type LiveDriverJob = DriverJob & {
  place: LivePlace;
  diversion: LiveDiversion | null;
  /** Questions turned on for this job's client and template. Shown above step 0. */
  captureKeys: JourneyCaptureKey[];
};

type LiveSqlRow = DriverJob & {
  gpstime_nz: string | null;
  fix_polltime: string | null;
  vineyard_meters: number | null;
  winery_meters: number | null;
  lat: number | null;
  lng: number | null;
  journey_meters: number | null;
};

function coordOf(value: unknown): number | null {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function metersOf(value: unknown): number | null {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? Math.round(n) : null;
}

function flagOf(value: unknown): boolean | null {
  if (value == null) return null;
  if (value === true || value === 1 || value === 't' || value === 'true') return true;
  if (value === false || value === 0 || value === 'f' || value === 'false') return false;
  return null;
}

function fenceOf(value: unknown): GateFenceKind | null {
  if (value === 'hard' || value === 'soft' || value === 'manual') return value;
  return null;
}

export async function loadLiveDriverJobs(): Promise<{
  rows: LiveDriverJob[];
  running: boolean;
  intervalSeconds: number;
  serverNowMs: number;
  nextReadAtMs: number | null;
}> {
  await ensureTblDriverJobsSchema();
  await ensureDriverDiversionsSchema();
  await ensureCurrentLocationsSchema();
  await fillCurrentLocationGpsTimeNz();
  await fillGateGpsTimes();
  const settings = await loadCurrentLocationSettings();
  const schedule = driverLocationSchedule();

  const sqlRows = await query<LiveSqlRow>(
    `WITH open_jobs AS (
       SELECT ${DRIVER_JOB_COLUMNS},
              btrim(coalesce(nullif(btrim(coalesce(vineyard_geo_fence, '')), ''), vineyard_name, '')) AS vineyard_fence,
              btrim(coalesce(nullif(btrim(coalesce(winery_geo_fence, '')), ''), winery_name, '')) AS winery_fence
       FROM tbl_driver_jobs
     ),
     located AS (
       SELECT j.id,
              j.vineyard_fence,
              j.winery_fence,
              lat.gpstime_nz,
              lat.polltime,
              lat.lat,
              lat.lng
       FROM open_jobs j
       LEFT JOIN LATERAL (
         SELECT to_char(c.gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz,
                c.polltime,
                split_part(c.coordinates, ',', 1)::float8 AS lat,
                split_part(c.coordinates, ',', 2)::float8 AS lng
         FROM tbl_current_locations c
         WHERE c.coordinates ~ '^-?[0-9]+(\\.[0-9]+)?,-?[0-9]+(\\.[0-9]+)?$'
           AND c.gpstime_nz IS NOT NULL
           AND (
             (btrim(coalesce(j.imei, '')) <> '' AND btrim(c.imei) = btrim(j.imei))
             OR (
               btrim(coalesce(j.truck_id, '')) <> ''
               AND lower(btrim(c.truck_id)) = lower(btrim(j.truck_id))
             )
           )
           AND (
             nullif(btrim(coalesce(j.step_5_click, '')), '') IS NULL
             OR c.gpstime_nz <= nullif(btrim(j.step_5_click), '')::timestamp
           )
         ORDER BY CASE
                    WHEN btrim(coalesce(j.imei, '')) <> '' AND btrim(c.imei) = btrim(j.imei) THEN 0
                    ELSE 1
                  END,
                  c.gpstime_nz DESC,
                  c.id DESC
         LIMIT 1
       ) lat ON true
     )
     SELECT o.*,
            l.gpstime_nz,
            l.polltime AS fix_polltime,
            l.lat,
            l.lng,
            dist.vineyard_meters,
            dist.winery_meters,
            journey.journey_meters
     FROM open_jobs o
     LEFT JOIN located l ON l.id = o.id
     LEFT JOIN LATERAL (
       SELECT round(MIN(ST_Distance(
                ST_Transform(ST_Force2D(v.geom), 4326)::geography,
                ST_Transform(ST_Force2D(w.geom), 4326)::geography
              )))::int AS journey_meters
       FROM tbl_geofences v
       JOIN tbl_geofences w ON true
       WHERE v.geom IS NOT NULL
         AND w.geom IS NOT NULL
         AND o.vineyard_fence <> ''
         AND o.winery_fence <> ''
         AND lower(btrim(v.fence_name)) = lower(o.vineyard_fence)
         AND lower(btrim(w.fence_name)) = lower(o.winery_fence)
     ) journey ON true
     LEFT JOIN LATERAL (
       SELECT round(MIN(ST_Distance(
                ST_Transform(ST_Force2D(g.geom), 4326)::geography,
                ST_SetSRID(ST_MakePoint(l.lng, l.lat), 4326)::geography
              )) FILTER (WHERE lower(btrim(g.fence_name)) = lower(l.vineyard_fence)))::int AS vineyard_meters,
              round(MIN(ST_Distance(
                ST_Transform(ST_Force2D(g.geom), 4326)::geography,
                ST_SetSRID(ST_MakePoint(l.lng, l.lat), 4326)::geography
              )) FILTER (WHERE lower(btrim(g.fence_name)) = lower(l.winery_fence)))::int AS winery_meters
       FROM tbl_geofences g
       WHERE l.lat IS NOT NULL
         AND l.lng IS NOT NULL
         AND g.geom IS NOT NULL
         AND (
           (l.vineyard_fence <> '' AND lower(btrim(g.fence_name)) = lower(l.vineyard_fence))
           OR (l.winery_fence <> '' AND lower(btrim(g.fence_name)) = lower(l.winery_fence))
         )
     ) dist ON true`,
  );

  const rows = sqlRows.map((row) => {
    const vineyardMeters = metersOf(row.vineyard_meters);
    const wineryMeters = metersOf(row.winery_meters);
    const job: LiveDriverJob = {
      id: Number(row.id),
      job_id: row.job_id,
      company_name: row.company_name,
      group_name: row.group_name,
      template: row.template,
      truck_id: row.truck_id,
      imei: row.imei,
      driver: row.driver,
      planned_start_time: row.planned_start_time,
      winery_name: row.winery_name,
      vineyard_name: row.vineyard_name,
      winery_geo_fence: row.winery_geo_fence,
      vineyard_geo_fence: row.vineyard_geo_fence,
      step_0_click: row.step_0_click,
      step_1_click: row.step_1_click,
      step_1_manual: flagOf(row.step_1_manual),
      step_1_fence: fenceOf(row.step_1_fence),
      start_vineyard_meters: metersOf(row.start_vineyard_meters),
      truck_rego: row.truck_rego,
      trailer_rego: row.trailer_rego,
      confirmed_driver: row.confirmed_driver,
      step_2_click: row.step_2_click,
      step_3_click: row.step_3_click,
      step_4_click: row.step_4_click,
      step_5_click: row.step_5_click,
      step_2_manual: flagOf(row.step_2_manual),
      step_3_manual: flagOf(row.step_3_manual),
      step_4_manual: flagOf(row.step_4_manual),
      step_5_manual: flagOf(row.step_5_manual),
      step_2_fence: fenceOf(row.step_2_fence),
      step_3_fence: fenceOf(row.step_3_fence),
      step_4_fence: fenceOf(row.step_4_fence),
      step_5_fence: fenceOf(row.step_5_fence),
      step_2_soft_gps: row.step_2_soft_gps?.trim() || null,
      step_2_hard_gps: row.step_2_hard_gps?.trim() || null,
      step_3_soft_gps: row.step_3_soft_gps?.trim() || null,
      step_3_hard_gps: row.step_3_hard_gps?.trim() || null,
      step_4_soft_gps: row.step_4_soft_gps?.trim() || null,
      step_4_hard_gps: row.step_4_hard_gps?.trim() || null,
      step_5_hard_gps: row.step_5_hard_gps?.trim() || null,
      step_1_away_gps: row.step_1_away_gps?.trim() || null,
      step_1_away_meters: metersOf(row.step_1_away_meters),
      step_2_away_gps: row.step_2_away_gps?.trim() || null,
      step_2_away_meters: metersOf(row.step_2_away_meters),
      step_3_away_gps: row.step_3_away_gps?.trim() || null,
      step_3_away_meters: metersOf(row.step_3_away_meters),
      step_4_away_gps: row.step_4_away_gps?.trim() || null,
      step_4_away_meters: metersOf(row.step_4_away_meters),
      vwork_account: row.vwork_account,
      field_docket_number: row.field_docket_number,
      final_load: row.final_load,
      contains_mog: row.contains_mog,
      weighbridge_weight: row.weighbridge_weight,
      has_weighbridge_photo: flagOf(row.has_weighbridge_photo),
      opened_by: row.opened_by?.trim() || null,
      custom_fields: row.custom_fields,
      place: {
        vineyardMeters,
        vineyardInside: vineyardMeters === 0,
        wineryMeters,
        wineryInside: wineryMeters === 0,
        gpstimeNz: row.gpstime_nz?.trim() || null,
        fetchedAt: row.fix_polltime?.trim() || null,
        lat: coordOf(row.lat),
        lng: coordOf(row.lng),
        outMeters: metersOf(row.start_vineyard_meters),
        backMeters: metersOf(row.journey_meters),
        checkpointStep: null,
        checkpointAlert: null,
        checkpointCrossedAt: null,
        checkpointRemind: false,
        ghost: gpsGhostFromFixes({
          fixes: [],
          vineyardMeters,
          wineryMeters,
          outMeters: metersOf(row.start_vineyard_meters),
          backMeters: metersOf(row.journey_meters),
          limitMeters: settings.confirmAwayMeters,
          latestAt: row.gpstime_nz?.trim() || null,
        }),
      },
      diversion: null,
      captureKeys: [],
    };
    return job;
  });

  const tracked = rows.filter((job) => Boolean(job.step_1_click?.trim()));
  const tracks = await loadDepartureFixes(
    tracked.map((job) => ({
      id: job.id,
      imei: job.imei?.trim() || '',
      truck: job.truck_id?.trim() || '',
      since: job.step_1_click?.trim() || '',
      until: job.step_5_click?.trim() || '',
      vineyardFence: (job.vineyard_geo_fence || job.vineyard_name || '').trim(),
      wineryFence: (job.winery_geo_fence || job.winery_name || '').trim(),
    })),
  );
  for (const job of rows) {
    const fixes = tracks.get(job.id) ?? [];
    job.place.ghost = gpsGhostFromFixes({
      fixes,
      vineyardMeters: job.place.vineyardMeters,
      wineryMeters: job.place.wineryMeters,
      outMeters: job.place.outMeters,
      backMeters: job.place.backMeters,
      limitMeters: settings.confirmAwayMeters,
      latestAt: job.place.gpstimeNz,
    });
    const done = completedGateCount(job);
    const step = done === 1 ? 2 : done === 2 ? 3 : done === 3 ? 4 : done === 4 ? 5 : null;
    job.place.checkpointStep = step;
    if (!step) continue;
    if (step === 5) {
      const finish = wineryFinish({
        step4At: job.step_4_click?.trim() ?? '',
        step4Fence: job.step_4_fence,
        limitMeters: settings.confirmAwayMeters,
        fixes,
        latestMeters: job.place.wineryMeters,
        latestAt: job.place.gpstimeNz,
      });
      job.place.checkpointAlert = finish.proximity;
      job.place.checkpointCrossedAt = finish.crossedAt;
      job.place.checkpointRemind = finish.remind;
      continue;
    }
    if (step === 3) {
      const depart = vineyardDeparture({
        step2Manual: job.step_2_manual === true,
        step2At: job.step_2_click?.trim() ?? '',
        limitMeters: settings.confirmAwayMeters,
        fixes,
      });
      job.place.checkpointAlert = depart.proximity;
      job.place.checkpointCrossedAt = depart.crossedAt;
      job.place.checkpointRemind = depart.remind;
      continue;
    }
    const meters = step === 4 ? job.place.wineryMeters : job.place.vineyardMeters;
    job.place.checkpointAlert = fenceProximity(step, meters, false, settings.confirmAwayMeters);
  }

  const ids = rows.map((row) => row.id);
  if (ids.length > 0) {
    const open = await query<{
      driver_job_id: number;
      type_name: string;
      note: string | null;
      expected_duration: string | null;
      started_at: string;
    }>(
      `SELECT driver_job_id,
              type_name,
              note,
              expected_duration,
              to_char(started_at, 'YYYY-MM-DD HH24:MI:SS') AS started_at
       FROM tbl_driver_job_diversions
       WHERE ended_at IS NULL
         AND driver_job_id = ANY($1::int[])`,
      [ids],
    );
    const byJob = new Map(open.map((row) => [Number(row.driver_job_id), row]));
    for (const job of rows) {
      const hit = byJob.get(job.id);
      if (!hit) continue;
      job.diversion = {
        typeName: hit.type_name,
        note: hit.note?.trim() || null,
        expectedDuration: hit.expected_duration,
        startedAt: hit.started_at,
      };
    }
  }

  const captureIndex = await loadCaptureIndex();
  for (const job of rows) {
    job.captureKeys = resolveCaptureKeys(captureIndex, job.vwork_account, job.template);
  }

  return { rows, ...schedule };
}
