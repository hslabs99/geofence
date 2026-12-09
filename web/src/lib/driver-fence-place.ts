import { query } from '@/lib/db';
import { guessFenceKind, resolveDriverPlace, type DriverPlace } from '@/lib/driver-place';

type KindName = { name: string | null; kind: string | null; weight: number | string | null };

const CACHE_MS = 60_000;

let kindCache: { at: number; map: Map<string, 'winery' | 'vineyard'> } | null = null;
let kindFlight: Promise<Map<string, 'winery' | 'vineyard'>> | null = null;

function addKind(
  scores: Map<string, { winery: number; vineyard: number }>,
  name: string | null | undefined,
  kind: string | null | undefined,
  weight: number,
): void {
  const key = name?.trim().toLowerCase() ?? '';
  if (!key || key === 'outside fence') return;
  const side = kind?.trim().toLowerCase();
  if (side !== 'winery' && side !== 'vineyard') return;
  const row = scores.get(key) ?? { winery: 0, vineyard: 0 };
  row[side] += weight;
  scores.set(key, row);
}

async function loadFenceKinds(): Promise<Map<string, 'winery' | 'vineyard'>> {
  const scores = new Map<string, { winery: number; vineyard: number }>();
  try {
    const rows = await query<KindName>(
      `SELECT btrim(gpsname) AS name, lower(btrim(type)) AS kind, 2 AS weight
       FROM tbl_gpsmappings
       WHERE type IN ('Winery', 'Vineyard') AND gpsname IS NOT NULL AND btrim(gpsname) <> ''
       UNION ALL
       SELECT btrim(vwname), lower(btrim(type)), 2
       FROM tbl_gpsmappings
       WHERE type IN ('Winery', 'Vineyard') AND vwname IS NOT NULL AND btrim(vwname) <> ''`,
    );
    for (const row of rows) addKind(scores, row.name, row.kind, Number(row.weight) || 1);
  } catch {
    /* names on jobs and the fence name itself still classify the place */
  }
  try {
    const rows = await query<KindName>(
      `SELECT btrim(winery_geo_fence) AS name, 'winery' AS kind, 1 AS weight
       FROM tbl_driver_jobs
       WHERE winery_geo_fence IS NOT NULL AND btrim(winery_geo_fence) <> ''
       UNION ALL
       SELECT btrim(winery_name), 'winery', 1
       FROM tbl_driver_jobs
       WHERE winery_name IS NOT NULL AND btrim(winery_name) <> ''
       UNION ALL
       SELECT btrim(vineyard_geo_fence), 'vineyard', 1
       FROM tbl_driver_jobs
       WHERE vineyard_geo_fence IS NOT NULL AND btrim(vineyard_geo_fence) <> ''
       UNION ALL
       SELECT btrim(vineyard_name), 'vineyard', 1
       FROM tbl_driver_jobs
       WHERE vineyard_name IS NOT NULL AND btrim(vineyard_name) <> ''`,
    );
    for (const row of rows) addKind(scores, row.name, row.kind, Number(row.weight) || 1);
  } catch {
    /* a fence name that says winery or vineyard still classifies */
  }
  const map = new Map<string, 'winery' | 'vineyard'>();
  for (const [key, score] of scores) {
    if (score.winery > score.vineyard) map.set(key, 'winery');
    else if (score.vineyard > score.winery) map.set(key, 'vineyard');
    else {
      const guess = guessFenceKind(key);
      if (guess) map.set(key, guess);
    }
  }
  return map;
}

export function fenceKindIndex(): Promise<Map<string, 'winery' | 'vineyard'>> {
  if (kindCache && Date.now() - kindCache.at < CACHE_MS) return Promise.resolve(kindCache.map);
  if (kindFlight) return kindFlight;
  kindFlight = loadFenceKinds()
    .then((map) => {
      kindCache = { at: Date.now(), map };
      return map;
    })
    .finally(() => {
      kindFlight = null;
    });
  return kindFlight;
}

export async function driverPlaceForFences(
  hard: string | null | undefined,
  soft: string | null | undefined,
): Promise<DriverPlace | null> {
  const kinds = await fenceKindIndex();
  return resolveDriverPlace(hard, soft, kinds);
}

function truckKeys(values: (string | null | undefined)[]): string[] {
  const keys: string[] = [];
  for (const value of values) {
    const key = value?.trim().toLowerCase() ?? '';
    if (key && !keys.includes(key)) keys.push(key);
  }
  return keys;
}

/** A job is running once the driver has started it and has not ended it. */
export async function driverHasRunningJob(input: {
  imei?: string | null;
  trucks?: (string | null | undefined)[];
}): Promise<boolean> {
  const imei = input.imei?.trim() ?? '';
  const trucks = truckKeys(input.trucks ?? []);
  if (!imei && trucks.length === 0) return false;
  try {
    const rows = await query<{ running: boolean }>(
      `SELECT EXISTS (
         SELECT 1
         FROM tbl_driver_jobs
         WHERE step_1_click IS NOT NULL
           AND step_5_click IS NULL
           AND (
             ($1 <> '' AND btrim(coalesce(imei, '')) = $1)
             OR (cardinality($2::text[]) > 0 AND lower(btrim(coalesce(truck_id, ''))) = ANY($2::text[]))
             OR (cardinality($2::text[]) > 0 AND lower(btrim(coalesce(truck_rego, ''))) = ANY($2::text[]))
           )
       ) AS running`,
      [imei, trucks],
    );
    return rows[0]?.running === true;
  } catch {
    return false;
  }
}
