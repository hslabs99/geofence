import { query } from '@/lib/db';
import { loadCurrentLocationSettings } from '@/lib/current-location-poll';
import { completedGateCount, fenceGpsAtClick, isPhoneLocalStamp, type DriverJob, type GateFenceKind, type JobLegs } from '@/lib/driver-jobs';
import type { GateSpeechKey } from '@/lib/gate-speech-scenarios';

/**
 * Shown on step 1 when the truck is outside the winery and no earlier GPS departure is available.
 * When a drive start or a winery exit is known, the step offers those times instead.
 */
export const START_AWAY_WARNING =
  'You are starting a job you are not in or near the winery. Confirm you are starting from your current location.';

export const START_AWAY_CHOICE =
  'You are not near the winery. When should this job start?';

const COORD = `^-?[0-9]+(\\.[0-9]+)?,-?[0-9]+(\\.[0-9]+)?$`;

export type GateProximity = {
  step: 2 | 3 | 4 | 5;
  target: 'vineyard' | 'winery';
  fence: string | null;
  meters: number | null;
  inside: boolean;
  beenInside: boolean;
  proximity: 'yellow' | 'red' | null;
  /**
   * New Zealand GPS time of the fence exit, when the red mark is a real crossing.
   * Empty for the heading-to-winery reminder, because that tap is the departure record.
   */
  crossedAt: string | null;
  /** True when the red mark is a reminder to tap gate 3, not a fence exit. */
  remind: boolean;
  limitMeters: number;
  gpstimeNz: string | null;
  fetchedAt: string | null;
  /** Set when a click now would be a false fence transition. */
  warning: string | null;
  /**
   * Spoken alert that replaces the step colour while Arrive vineyard is still open.
   * Set only after a hard vineyard visit. Empty for every other gate.
   */
  speechKey?: GateSpeechKey | null;
};

type FixRow = {
  gpstime_nz: string | null;
  polltime: string | null;
  meters: number | null;
};

function fenceFor(job: DriverJob, step: 2 | 3 | 4 | 5): { target: 'vineyard' | 'winery'; fence: string } {
  const target = step === 4 || step === 5 ? 'winery' : 'vineyard';
  const fence = (target === 'vineyard' ? job.vineyard_geo_fence || job.vineyard_name : job.winery_geo_fence || job.winery_name)?.trim() || '';
  return { target, fence };
}

function sinceFor(job: DriverJob, step: 2 | 3 | 4 | 5): string {
  const stamp = step === 5 ? job.step_4_click : step === 4 ? job.step_3_click : job.step_1_click;
  return stamp?.trim() ?? '';
}

function awayText(meters: number): string {
  const shown = meters.toLocaleString('en-NZ');
  return `${shown} ${meters === 1 ? 'meter' : 'meters'}`;
}

/** Fixes for this device since the previous gate, oldest first, with metres to the fence edge. */
async function fixesSince(imei: string, truck: string, fence: string, since: string): Promise<FixRow[]> {
  return query<FixRow>(
    `SELECT to_char(c.gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz,
            c.polltime,
            round(MIN(
              ST_Distance(
                ST_Transform(ST_Force2D(g.geom), 4326)::geography,
                ST_SetSRID(ST_MakePoint(
                  split_part(c.coordinates, ',', 2)::float8,
                  split_part(c.coordinates, ',', 1)::float8
                ), 4326)::geography
              )
            ))::int AS meters
     FROM (
       SELECT id, gpstime_nz, polltime, coordinates
       FROM tbl_current_locations
       WHERE coordinates ~ '^-?[0-9]+(\\.[0-9]+)?,-?[0-9]+(\\.[0-9]+)?$'
         AND (
           ($1 <> '' AND btrim(imei) = $1)
           OR ($2 <> '' AND lower(btrim(truck_id)) = lower(btrim($2)))
         )
         AND (
           $4 = ''
           OR gpstime_nz >= $4::timestamp
           OR polltime >= $4
           OR id = (
             SELECT id
             FROM tbl_current_locations
             WHERE (
               ($1 <> '' AND btrim(imei) = $1)
               OR ($2 <> '' AND lower(btrim(truck_id)) = lower(btrim($2)))
             )
             ORDER BY id DESC
             LIMIT 1
           )
         )
       ORDER BY id DESC
       LIMIT 400
     ) c
     JOIN tbl_geofences g
       ON g.geom IS NOT NULL
      AND lower(btrim(g.fence_name)) = lower(btrim($3))
     GROUP BY c.id, c.gpstime_nz, c.polltime
     ORDER BY c.id ASC`,
    [imei, truck, fence, since],
  );
}

/**
 * Marker the driver button shows for an arrival checkpoint.
 * Yellow is the soft approach (within the confirm distance, still outside).
 * Red is inside the arrival fence.
 * Gate 3 uses vineyardDeparture instead of this.
 */
export function fenceProximity(
  step: 2 | 3 | 4,
  meters: number | null,
  beenInside: boolean,
  limitMeters: number,
): 'yellow' | 'red' | null {
  if (meters == null) return null;
  if (step === 2 || step === 4) {
    if (meters === 0) return 'red';
    if (meters <= limitMeters) return 'yellow';
    return null;
  }
  if (beenInside && meters !== 0) return 'red';
  return null;
}

/**
 * Speech for an untapped Arrive vineyard after the track has been inside the hard fence.
 * Soft band: ask if they are leaving. Outside that band: they have left.
 * The flag clears on the next approach, so a later soft entry is an arrival again.
 * A visit that never enters the hard fence keeps the normal arrival clip.
 * Step 2 is not saved.
 */
export function unregisteredVineyardSpeech(metersList: (number | null)[], limitMeters: number): GateSpeechKey | null {
  let armed = false;
  let left = false;
  let known: number | null = null;
  for (const meters of metersList) {
    if (meters == null) continue;
    known = meters;
    if (meters === 0) {
      armed = true;
      left = false;
    } else if (meters <= limitMeters) {
      left = false;
    } else if (armed) {
      left = true;
      armed = false;
    }
  }
  if (known == null || known === 0) return null;
  if (known <= limitMeters) return armed ? 'leaving-vineyard' : null;
  return left ? 'red-3' : null;
}

function readingFromFixes(step: 2 | 3 | 4, target: 'vineyard' | 'winery', fence: string, limitMeters: number, fixes: FixRow[]): GateProximity {
  const latest = fixes.length > 0 ? fixes[fixes.length - 1] : null;
  const meters = latest?.meters == null ? null : Number(latest.meters);
  const inside = meters === 0;
  const beenInside = fixes.some((fix) => fix.meters === 0);
  const proximity = fenceProximity(step, meters, beenInside, limitMeters);
  let crossedAt: string | null = null;

  if (proximity === 'red' && (step === 2 || step === 4)) {
    const entry = [...fixes].reverse().find((fix) => fix.meters !== 0);
    const entryIndex = entry ? fixes.indexOf(entry) + 1 : 0;
    crossedAt = fixes[entryIndex]?.gpstime_nz ?? latest?.gpstime_nz ?? null;
  }

  // Leaving the vineyard has no approach warning. The first fix outside is already the tap.
  if (proximity === 'red' && step === 3) {
    const lastInside = fixes.reduce((found, fix, index) => (fix.meters === 0 ? index : found), -1);
    const left = fixes[lastInside + 1];
    crossedAt = left?.gpstime_nz ?? latest?.gpstime_nz ?? null;
  }

  return {
    step,
    target,
    fence,
    meters,
    inside,
    beenInside,
    proximity,
    crossedAt,
    remind: false,
    limitMeters,
    gpstimeNz: latest?.gpstime_nz ?? null,
    fetchedAt: latest?.polltime ?? null,
    warning: warningFor(step, target, fence, meters, inside, beenInside, limitMeters),
    speechKey: step === 2 ? unregisteredVineyardSpeech(fixes.map((fix) => (fix.meters == null ? null : Number(fix.meters))), limitMeters) : null,
  };
}

function warningFor(
  step: 2 | 3 | 4,
  target: 'vineyard' | 'winery',
  fence: string,
  meters: number | null,
  inside: boolean,
  beenInside: boolean,
  limitMeters: number,
): string | null {
  if (step === 3) {
    if (!fence) return 'This job has no vineyard GPS fence. Please confirm you are leaving the vineyard now.';
    if (meters == null) return 'We have no GPS reading for this truck. Please confirm you are leaving the vineyard now.';
    if (inside) return 'You are still inside the vineyard. Please confirm you are leaving the vineyard now.';
    if (meters <= limitMeters) return null;
    if (!beenInside) return 'You have not been in the vineyard. Please confirm you are leaving the vineyard now.';
    return null;
  }
  if (!fence) return `This job has no ${target} GPS fence. Please confirm you are arriving at the ${target}.`;
  if (meters == null) return `We have no GPS reading for this truck. Please confirm you are arriving at the ${target}.`;
  if (meters <= limitMeters) return null;
  return `Are you sure you are arriving at the ${target}? Your last GPS reading has you ${awayText(meters)} away from it.`;
}

export type DepartureFix = {
  gpstimeNz: string | null;
  polltime: string | null;
  vineyardMeters: number | null;
  wineryMeters: number | null;
};

export type VineyardDeparture = {
  proximity: 'red' | null;
  crossedAt: string | null;
  /** Reminder only. The driver's gate 3 tap is the departure time. */
  remind: boolean;
};

const NO_DEPARTURE: VineyardDeparture = { proximity: null, crossedAt: null, remind: false };

function metersOf(value: unknown): number | null {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? Math.round(n) : null;
}

/** GPS clock when the fix has one. The poll clock is only a stand-in when GPS time is missing. */
function clockOf(fix: DepartureFix): string {
  const gps = fix.gpstimeNz?.trim() ?? '';
  if (gps) return gps;
  return fix.polltime?.trim() ?? '';
}

function atOrBefore(fix: DepartureFix, step2At: string): boolean {
  if (!step2At) return false;
  const clock = clockOf(fix);
  return clock !== '' && clock <= step2At;
}

function usableFixes(fixes: DepartureFix[]): DepartureFix[] {
  return fixes.filter((fix) => fix.vineyardMeters != null);
}

/**
 * Last fix at the gate 2 tap, then every later fix.
 * A later GPS time stays in the later list even when its poll time is earlier than the tap.
 */
function splitAtGate2(fixes: DepartureFix[], step2At: string): { arrival: DepartureFix | null; after: DepartureFix[]; all: DepartureFix[] } {
  const all = usableFixes(fixes);
  if (all.length === 0) return { arrival: null, after: [], all };
  const tap = step2At.trim();
  if (!tap) return { arrival: all[0], after: all.slice(1), all };

  let arrival: DepartureFix | null = null;
  const after: DepartureFix[] = [];
  for (const fix of all) {
    if (atOrBefore(fix, tap)) arrival = fix;
    else after.push(fix);
  }
  if (!arrival) return { arrival: all[0], after: all.slice(1), all };
  return { arrival, after, all };
}

/** Red while the latest fix is outside the polygon. The time is the fix after the last inside fix. */
function polygonExit(fixes: DepartureFix[]): VineyardDeparture {
  const lastInside = fixes.reduce((found, fix, index) => (fix.vineyardMeters === 0 ? index : found), -1);
  const latest = fixes.length > 0 ? fixes[fixes.length - 1] : null;
  if (lastInside < 0 || latest == null || latest.vineyardMeters === 0) return NO_DEPARTURE;
  const left = fixes[lastInside + 1] ?? latest;
  return { proximity: 'red', crossedAt: left.gpstimeNz ?? latest.gpstimeNz ?? null, remind: false };
}

/**
 * Hard vineyard exit whose leave is after the gate 2 tap.
 * A manual arrival still counts once a later fix is inside the polygon and the latest fix is outside it.
 * An exit whose GPS time is at or before the tap stays off, so the drive in does not page the driver.
 */
function hardExitAfterTap(fixes: DepartureFix[], step2At: string): VineyardDeparture | null {
  const exit = polygonExit(fixes);
  if (exit.proximity !== 'red') return null;
  const tap = step2At.trim();
  const at = exit.crossedAt?.trim() ?? '';
  if (tap && at && at <= tap) return null;
  return exit;
}

/**
 * Gate 3 marker after gate 2.
 * A leave of the hard polygon after the tap goes red, including when gate 2 was manual.
 * A tap inside the soft band goes red on the first later fix outside the band.
 * A manual tap that never enters the polygon goes red once the truck is moving away from the vineyard
 * toward the winery. That red is only a reminder.
 */
export function vineyardDeparture(input: {
  step2Manual: boolean;
  step2At: string;
  limitMeters: number;
  fixes: DepartureFix[];
}): VineyardDeparture {
  const { arrival, after, all } = splitAtGate2(input.fixes, input.step2At);
  const hard = hardExitAfterTap(all, input.step2At);
  if (hard) return hard;

  if (arrival?.vineyardMeters === 0) return polygonExit(all);

  if (!input.step2Manual) {
    const exit = after.find((fix) => (fix.vineyardMeters ?? 0) > input.limitMeters);
    if (!exit) return NO_DEPARTURE;
    return { proximity: 'red', crossedAt: exit.gpstimeNz ?? null, remind: false };
  }

  // Pairs after the tap only. The reading at the tap is not the start of the trip home.
  const tap = input.step2At.trim();
  const moving = all.filter((fix) => {
    if (!tap) return true;
    const clock = clockOf(fix);
    return clock === '' || clock > tap;
  });
  for (let i = 1; i < moving.length; i++) {
    const prev = moving[i - 1];
    const cur = moving[i];
    if (prev.vineyardMeters == null || cur.vineyardMeters == null) continue;
    const vineyardDelta = cur.vineyardMeters - prev.vineyardMeters;
    if (vineyardDelta <= 0 || cur.vineyardMeters <= input.limitMeters) continue;
    const prevWinery = prev.wineryMeters;
    const curWinery = cur.wineryMeters;
    const wineryKnown = prevWinery != null && curWinery != null;
    const wineryDelta = wineryKnown ? prevWinery - curWinery : null;
    if (wineryKnown && (wineryDelta == null || wineryDelta <= 0)) continue;
    if (vineyardDelta < 30 && (wineryDelta == null || wineryDelta < 30)) continue;
    return { proximity: 'red', crossedAt: null, remind: true };
  }
  return NO_DEPARTURE;
}

/** Soft-band and hard-polygon GPS times for one fence crossing. */
export type GpsFenceTimes = {
  softAt: string | null;
  hardAt: string | null;
};

/** Soft is the entrance band around a fence. Hard is inside the fence. */
export type GpsPlaceBand = 'soft' | 'hard' | null;

/** Where the GPS track sits on the live board. Driver taps do not move this. */
export type GpsGhost = {
  place: 'out' | 'vineyard' | 'back' | 'winery' | 'away';
  /** Share of the active road already covered. Empty while the fix is inside a place, or after the winery. */
  percent: number | null;
  /**
   * Latest GPS fix against the vineyard.
   * Soft is the entrance band. Hard is inside the fence. Empty when the fix is outside both.
   */
  vineyard: GpsPlaceBand;
  /** Latest GPS fix against the winery. Soft is the entrance band. Hard is inside the fence. */
  winery: GpsPlaceBand;
  vineyardEnter: GpsFenceTimes;
  vineyardLeave: GpsFenceTimes;
  wineryEnter: GpsFenceTimes;
  wineryLeave: GpsFenceTimes;
};

function fenceTimes(): GpsFenceTimes {
  return { softAt: null, hardAt: null };
}

/** Latest fix against one fence. Hard is inside. Soft is the entrance band. */
function placeBand(meters: number | null, limit: number): GpsPlaceBand {
  if (meters == null) return null;
  if (meters === 0) return 'hard';
  if (meters <= limit) return 'soft';
  return null;
}

function sameFix(left: DepartureFix | undefined, meters: number | null, at: string | null, which: 'vineyard' | 'winery'): boolean {
  if (!left) return false;
  const stored = which === 'vineyard' ? left.vineyardMeters : left.wineryMeters;
  return stored === meters && clockOf(left) === (at ?? '');
}

/**
 * GPS-only place for one job.
 * The soft band and the hard polygon are both visits. A soft arrival sits in the place,
 * and leaving that band is the departure. vineyard and winery say whether the latest fix
 * is in the soft entrance band or inside the hard fence. Before the first vineyard visit
 * the truck is on the road out. After it leaves, the return road runs until the winery
 * band. Leaving the winery band parks the truck on the end-job side. The winery at the
 * start of the job is not an arrival. Driver taps do not move this.
 */
export function gpsGhostFromFixes(input: {
  fixes: DepartureFix[];
  vineyardMeters: number | null;
  wineryMeters: number | null;
  /** Metres from the job-start fix to the vineyard fence. */
  outMeters: number | null;
  /** Metres from the vineyard fence to the winery fence. */
  backMeters: number | null;
  /** Soft band around each fence. The same distance the driver buttons use. */
  limitMeters: number;
  latestAt?: string | null;
}): GpsGhost {
  const vineyardEnter = fenceTimes();
  const vineyardLeave = fenceTimes();
  const wineryEnter = fenceTimes();
  const wineryLeave = fenceTimes();
  const samples = input.fixes.slice();
  const latestAt = input.latestAt?.trim() || null;
  const last = samples[samples.length - 1];
  if (
    (input.vineyardMeters != null || input.wineryMeters != null) &&
    (!sameFix(last, input.vineyardMeters, latestAt, 'vineyard') || !sameFix(last, input.wineryMeters, latestAt, 'winery'))
  ) {
    samples.push({
      gpstimeNz: latestAt,
      polltime: null,
      vineyardMeters: input.vineyardMeters,
      wineryMeters: input.wineryMeters,
    });
  }

  let phase: GpsGhost['place'] = 'out';
  let prevVineSoft = false;
  let prevVineHard = false;
  let prevWineSoft = false;
  let prevWineHard = false;
  let wineryVisited = false;

  for (const fix of samples) {
    const at = clockOf(fix) || null;
    if (!wineryVisited && fix.vineyardMeters != null) {
      const inSoft = fix.vineyardMeters <= input.limitMeters;
      const inHard = fix.vineyardMeters === 0;
      if (inSoft) {
        phase = 'vineyard';
        if (!vineyardEnter.softAt) vineyardEnter.softAt = at;
        vineyardLeave.softAt = null;
      } else if (prevVineSoft) {
        phase = 'back';
        vineyardLeave.softAt = at;
      }
      if (inHard) {
        if (!vineyardEnter.hardAt) vineyardEnter.hardAt = at;
        vineyardLeave.hardAt = null;
      } else if (prevVineHard) {
        vineyardLeave.hardAt = at;
      }
      prevVineSoft = inSoft;
      prevVineHard = inHard;
    }

    if ((phase === 'back' || phase === 'winery' || phase === 'away') && fix.wineryMeters != null) {
      const inSoft = fix.wineryMeters <= input.limitMeters;
      const inHard = fix.wineryMeters === 0;
      if (inSoft) {
        phase = 'winery';
        wineryVisited = true;
        if (!wineryEnter.softAt) wineryEnter.softAt = at;
        wineryLeave.softAt = null;
      } else if (prevWineSoft) {
        phase = 'away';
        wineryLeave.softAt = at;
      }
      if (inHard) {
        if (!wineryEnter.hardAt) wineryEnter.hardAt = at;
        wineryLeave.hardAt = null;
      } else if (prevWineHard) {
        wineryLeave.hardAt = at;
      }
      prevWineSoft = inSoft;
      prevWineHard = inHard;
    }
  }

  const remaining = phase === 'out' ? input.vineyardMeters : phase === 'back' ? input.wineryMeters : null;
  const total = phase === 'out' ? input.outMeters : phase === 'back' ? input.backMeters : null;
  const percent =
    remaining == null || total == null || total <= 0
      ? null
      : Math.min(100, Math.max(0, Math.round((1 - remaining / total) * 100)));
  const vineyard = placeBand(input.vineyardMeters, input.limitMeters);
  const winery = placeBand(input.wineryMeters, input.limitMeters);

  return { place: phase, percent, vineyard, winery, vineyardEnter, vineyardLeave, wineryEnter, wineryLeave };
}

/**
 * End-job marker after a winery arrival.
 * A soft or hard arrival goes red on the first later fix outside the soft band.
 * Parking in the soft band, including just outside the polygon, stays quiet.
 * A manual arrival never entered that band, but the driver has still said they are at the winery.
 * After any of those arrivals, driving further away from the closest point raises the same end-job prompt.
 * The winery stop at the start of the job is not this leave.
 */
export function wineryFinish(input: {
  step4At: string;
  step4Fence: GateFenceKind | null;
  limitMeters: number;
  fixes: DepartureFix[];
  latestMeters?: number | null;
  latestAt?: string | null;
}): VineyardDeparture {
  const tap = input.step4At.trim();
  const samples = input.fixes.slice();
  const latestAt = input.latestAt?.trim() || null;
  if (input.latestMeters != null && !sameFix(samples[samples.length - 1], input.latestMeters, latestAt, 'winery')) {
    samples.push({
      gpstimeNz: latestAt,
      polltime: null,
      vineyardMeters: null,
      wineryMeters: input.latestMeters,
    });
  }

  let seenInside = input.step4Fence === 'soft' || input.step4Fence === 'hard';
  let leftAt: string | null = null;
  for (const fix of samples) {
    if (fix.wineryMeters == null) continue;
    const clock = clockOf(fix);
    if (tap && (clock === '' || clock <= tap)) continue;
    const inBand = fix.wineryMeters <= input.limitMeters;
    if (inBand) {
      seenInside = true;
      leftAt = null;
      continue;
    }
    if (seenInside && leftAt == null) leftAt = clock || null;
  }

  const latest = [...samples].reverse().find((fix) => fix.wineryMeters != null);
  const meters = input.latestMeters ?? latest?.wineryMeters ?? null;
  if (seenInside) {
    if (meters == null || meters <= input.limitMeters) return NO_DEPARTURE;
    return { proximity: 'red', crossedAt: leftAt ?? latestAt, remind: false };
  }
  return droveAwayFromWinery(samples, tap, input.step4Fence, input.limitMeters) ?? NO_DEPARTURE;
}

/**
 * The driver tapped Arrive winery without entering the soft band, then moved off.
 * The closest reading at or after that tap is where they said the winery was.
 * Red once the latest fix is outside the band and at least one band-width further than that closest point.
 */
function droveAwayFromWinery(
  samples: DepartureFix[],
  tap: string,
  fence: GateFenceKind | null,
  limitMeters: number,
): VineyardDeparture | null {
  const manual = fence !== 'soft' && fence !== 'hard';
  let lastBefore: number | null = null;
  const after: { meters: number; at: string | null }[] = [];
  for (const fix of samples) {
    if (fix.wineryMeters == null) continue;
    const clock = clockOf(fix);
    if (tap && clock !== '' && clock <= tap) {
      lastBefore = fix.wineryMeters;
      continue;
    }
    if (tap && clock === '') continue;
    after.push({ meters: fix.wineryMeters, at: clock || null });
  }

  const beforeCounts = lastBefore != null && !(manual && lastBefore <= limitMeters);
  let nearest = beforeCounts ? lastBefore : null;
  for (const fix of after) {
    if (nearest == null || fix.meters < nearest) nearest = fix.meters;
  }
  const latest = after.length > 0 ? after[after.length - 1] : null;
  if (nearest == null || latest == null) return null;
  const gap = Math.max(30, limitMeters);
  if (latest.meters <= limitMeters || latest.meters < nearest + gap) return null;
  const crossed = after.find((fix) => fix.meters >= nearest + gap);
  return { proximity: 'red', crossedAt: crossed?.at ?? latest.at, remind: false };
}

type DepartureJob = {
  id: number;
  imei: string;
  truck: string;
  since: string;
  /** Last GPS clock to include. Empty keeps every later fix. */
  until: string;
  vineyardFence: string;
  wineryFence: string;
};

type DepartureSqlRow = {
  id: number;
  gpstime_nz: string | null;
  polltime: string | null;
  vineyard_meters: number | null;
  winery_meters: number | null;
};

/** Fixes since gate 1 for each job, oldest first, with metres to the vineyard and the winery. */
export async function loadDepartureFixes(jobs: DepartureJob[]): Promise<Map<number, DepartureFix[]>> {
  const wanted = jobs.filter((job) => job.vineyardFence.trim() !== '' || job.wineryFence.trim() !== '');
  const tracks = new Map<number, DepartureFix[]>();
  if (wanted.length === 0) return tracks;
  const rows = await query<DepartureSqlRow>(
    `SELECT j.id,
            c.gpstime_nz,
            c.polltime,
            round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(
                split_part(c.coordinates, ',', 2)::float8,
                split_part(c.coordinates, ',', 1)::float8
              ), 4326)::geography
            )) FILTER (WHERE lower(btrim(g.fence_name)) = lower(btrim(j.vineyard_fence))))::int AS vineyard_meters,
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
              polltime,
              coordinates
       FROM tbl_current_locations c
       WHERE c.coordinates ~ '^-?[0-9]+(\\.[0-9]+)?,-?[0-9]+(\\.[0-9]+)?$'
         AND (
           (j.imei <> '' AND btrim(c.imei) = j.imei)
           OR (j.truck <> '' AND lower(btrim(c.truck_id)) = lower(btrim(j.truck)))
         )
         AND (
           j.until_at = ''
           OR c.gpstime_nz <= NULLIF(j.until_at, '')::timestamp
           OR (c.gpstime_nz IS NULL AND c.polltime <= NULLIF(j.until_at, ''))
         )
         AND (
           j.since_at = ''
           OR c.gpstime_nz >= NULLIF(j.since_at, '')::timestamp
           OR c.polltime >= NULLIF(j.since_at, '')
           OR c.id = (
             SELECT c2.id
             FROM tbl_current_locations c2
             WHERE (
               (j.imei <> '' AND btrim(c2.imei) = j.imei)
               OR (j.truck <> '' AND lower(btrim(c2.truck_id)) = lower(btrim(j.truck)))
             )
             ORDER BY c2.id DESC
             LIMIT 1
           )
         )
       ORDER BY c.id DESC
       LIMIT 400
     ) c
     JOIN tbl_geofences g
       ON g.geom IS NOT NULL
      AND (
        (j.vineyard_fence <> '' AND lower(btrim(g.fence_name)) = lower(btrim(j.vineyard_fence)))
        OR (j.winery_fence <> '' AND lower(btrim(g.fence_name)) = lower(btrim(j.winery_fence)))
      )
     GROUP BY j.id, c.id, c.gpstime_nz, c.polltime
     ORDER BY j.id, c.id ASC`,
    [
      wanted.map((job) => job.id),
      wanted.map((job) => job.imei),
      wanted.map((job) => job.truck),
      wanted.map((job) => job.since),
      wanted.map((job) => job.until),
      wanted.map((job) => job.vineyardFence),
      wanted.map((job) => job.wineryFence),
    ],
  );
  for (const row of rows) {
    const id = Number(row.id);
    const list = tracks.get(id) ?? [];
    list.push({
      gpstimeNz: row.gpstime_nz?.trim() || null,
      polltime: row.polltime?.trim() || null,
      vineyardMeters: metersOf(row.vineyard_meters),
      wineryMeters: metersOf(row.winery_meters),
    });
    tracks.set(id, list);
  }
  return tracks;
}

function departureWarning(
  fence: string,
  meters: number | null,
  inside: boolean,
  beenInside: boolean,
  limitMeters: number,
  depart: VineyardDeparture,
): string | null {
  if (meters != null && meters > 0 && meters <= limitMeters) return null;
  if (depart.proximity === 'red' && depart.remind) {
    return 'You have not been in the vineyard. Please confirm you are leaving the vineyard now.';
  }
  if (depart.proximity === 'red' && !inside) return null;
  return warningFor(3, 'vineyard', fence, meters, inside, beenInside, limitMeters);
}

async function readDepartureProximity(job: DriverJob, fence: string, limitMeters: number): Promise<GateProximity> {
  const tracks = await loadDepartureFixes([
    {
      id: job.id,
      imei: job.imei?.trim() || '',
      truck: job.truck_id?.trim() || '',
      since: job.step_1_click?.trim() ?? '',
      until: '',
      vineyardFence: fence,
      wineryFence: (job.winery_geo_fence || job.winery_name)?.trim() || '',
    },
  ]);
  const fixes = tracks.get(job.id) ?? [];
  const latest = fixes.length > 0 ? fixes[fixes.length - 1] : null;
  const meters = latest?.vineyardMeters ?? null;
  const inside = meters === 0;
  const beenInside = fixes.some((fix) => fix.vineyardMeters === 0);
  const depart = vineyardDeparture({
    step2Manual: job.step_2_manual === true,
    step2At: job.step_2_click?.trim() ?? '',
    limitMeters,
    fixes,
  });
  return {
    step: 3,
    target: 'vineyard',
    fence,
    meters,
    inside,
    beenInside,
    proximity: depart.proximity,
    crossedAt: depart.crossedAt,
    remind: depart.remind,
    limitMeters,
    gpstimeNz: latest?.gpstimeNz ?? null,
    fetchedAt: latest?.polltime ?? null,
    warning: departureWarning(fence, meters, inside, beenInside, limitMeters, depart),
  };
}

/** Red once the truck has left the winery soft band after the stage 4 arrival. */
async function readFinishProximity(job: DriverJob, fence: string, limitMeters: number): Promise<GateProximity> {
  const tracks = await loadDepartureFixes([
    {
      id: job.id,
      imei: job.imei?.trim() || '',
      truck: job.truck_id?.trim() || '',
      since: job.step_1_click?.trim() ?? '',
      until: '',
      vineyardFence: (job.vineyard_geo_fence || job.vineyard_name)?.trim() || '',
      wineryFence: fence,
    },
  ]);
  const fixes = tracks.get(job.id) ?? [];
  const finish = wineryFinish({
    step4At: job.step_4_click?.trim() ?? '',
    step4Fence: job.step_4_fence,
    limitMeters,
    fixes,
  });
  const latest = [...fixes].reverse().find((fix) => fix.wineryMeters != null) ?? null;
  const meters = latest?.wineryMeters ?? null;
  return {
    step: 5,
    target: 'winery',
    fence,
    meters,
    inside: meters === 0,
    beenInside: fixes.some((fix) => fix.wineryMeters === 0) || job.step_4_fence === 'hard',
    proximity: finish.proximity,
    crossedAt: finish.crossedAt,
    remind: false,
    limitMeters,
    gpstimeNz: latest?.gpstimeNz ?? null,
    fetchedAt: latest?.polltime ?? null,
    warning: null,
  };
}

/** Distance and fence-transition marker for one gate. Step 4 and step 5 use the winery fence. */
export async function readStepProximity(job: DriverJob, step: 2 | 3 | 4 | 5): Promise<GateProximity> {
  const settings = await loadCurrentLocationSettings();
  const { target, fence } = fenceFor(job, step);
  const limitMeters = settings.confirmAwayMeters;
  if (!fence) {
    return {
      step,
      target,
      fence: null,
      meters: null,
      inside: false,
      beenInside: false,
      proximity: null,
      crossedAt: null,
      remind: false,
      limitMeters,
      gpstimeNz: null,
      fetchedAt: null,
      warning: step === 5 ? null : warningFor(step, target, '', null, false, false, limitMeters),
    };
  }
  if (step === 5) return readFinishProximity(job, fence, limitMeters);
  if (step === 3) return readDepartureProximity(job, fence, limitMeters);
  const fixes = await fixesSince(job.imei?.trim() || '', job.truck_id?.trim() || '', fence, sinceFor(job, step));
  return readingFromFixes(step, target, fence, limitMeters, fixes);
}

export type JobStartPlace = {
  wineryMeters: number | null;
  vineyardMeters: number | null;
  /** Inside the winery polygon, or inside the soft band around it. */
  nearWinery: boolean;
  limitMeters: number;
  fence: GateFenceKind;
};

/**
 * Latest truck fix against the winery and the vineyard.
 * Near means inside the winery polygon or within the same soft band used for the other gates.
 * The vineyard metres are the outbound leg, frozen onto the job when step 1 is saved.
 */
export async function readJobStart(job: DriverJob): Promise<JobStartPlace> {
  const limitMeters = (await loadCurrentLocationSettings()).confirmAwayMeters;
  const wineryFence = (job.winery_geo_fence || job.winery_name)?.trim() || '';
  const vineyardFence = (job.vineyard_geo_fence || job.vineyard_name)?.trim() || '';
  const imei = job.imei?.trim() || '';
  const truck = job.truck_id?.trim() || '';
  const empty = (fence: GateFenceKind): JobStartPlace => ({
    wineryMeters: null,
    vineyardMeters: null,
    nearWinery: false,
    limitMeters,
    fence,
  });
  if (!imei && !truck) return empty('manual');

  const rows = await query<{ winery_meters: number | null; vineyard_meters: number | null }>(
    `WITH fix AS (
       SELECT split_part(c.coordinates, ',', 2)::float8 AS lng,
              split_part(c.coordinates, ',', 1)::float8 AS lat
       FROM tbl_current_locations c
       WHERE c.coordinates ~ '${COORD}'
         AND (
           ($1 <> '' AND btrim(c.imei) = $1)
           OR ($2 <> '' AND lower(btrim(c.truck_id)) = lower(btrim($2)))
         )
       ORDER BY CASE
                  WHEN $1 <> '' AND btrim(c.imei) = $1 THEN 0
                  ELSE 1
                END,
                c.gpstime_nz DESC NULLS LAST,
                c.id DESC
       LIMIT 1
     )
     SELECT round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(fix.lng, fix.lat), 4326)::geography
            )) FILTER (WHERE $3 <> '' AND lower(btrim(g.fence_name)) = lower($3)))::int AS vineyard_meters,
            round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(fix.lng, fix.lat), 4326)::geography
            )) FILTER (WHERE $4 <> '' AND lower(btrim(g.fence_name)) = lower($4)))::int AS winery_meters
     FROM fix
     LEFT JOIN tbl_geofences g
       ON g.geom IS NOT NULL
      AND (
        ($3 <> '' AND lower(btrim(g.fence_name)) = lower($3))
        OR ($4 <> '' AND lower(btrim(g.fence_name)) = lower($4))
      )`,
    [imei, truck, vineyardFence, wineryFence],
  );
  const vineyardMeters = metersOf(rows[0]?.vineyard_meters);
  const wineryMeters = metersOf(rows[0]?.winery_meters);
  const nearWinery = wineryMeters != null && wineryMeters <= limitMeters;
  const fence: GateFenceKind = !nearWinery ? 'manual' : wineryMeters === 0 ? 'hard' : 'soft';
  return { wineryMeters, vineyardMeters, nearWinery, limitMeters, fence };
}

/** A stop this long is a real park-up. A shorter hold, such as a traffic light, stays in the same drive. */
const DRIVE_SETTLE_MINUTES = 5;
/** Fixes inside this radius of the stop's first point are still at that stop. */
const DRIVE_STOP_RADIUS_M = 80;
/** A winery exit and a drive start this close are the same departure. */
const SAME_DEPARTURE_MINUTES = 5;
const START_LOOKBACK = '48 hours';
const START_FIX_CAP = 2500;

const STAMP_MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

export type StartChoiceId = 'drive' | 'winery' | 'now';

export type StartChoice = {
  id: StartChoiceId;
  label: string;
  note: string | null;
  /** Verbatim GPS clock. Empty when the choice is the tap itself. */
  at: string | null;
  fence: GateFenceKind | null;
  vineyardMeters: number | null;
};

export type StartOffer = {
  message: string;
  choices: StartChoice[];
};

type StartFix = {
  at: string;
  lat: number;
  lng: number;
  wineryMeters: number | null;
  vineyardMeters: number | null;
};

function stampMinutes(stamp: string): number | null {
  const match = stamp.match(/^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})$/);
  if (!match) return null;
  const minutes = Date.UTC(
    Number(match[1]),
    Number(match[2]) - 1,
    Number(match[3]),
    Number(match[4]),
    Number(match[5]),
    Number(match[6]),
  );
  return Number.isFinite(minutes) ? minutes / 60000 : null;
}

function minutesApart(earlier: string, later: string): number | null {
  const a = stampMinutes(earlier);
  const b = stampMinutes(later);
  if (a == null || b == null) return null;
  return Math.abs(b - a);
}

function speakStamp(stamp: string): string {
  const match = stamp.match(/^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2})/);
  if (!match) return stamp;
  const month = STAMP_MONTHS[Number(match[2]) - 1] ?? match[2];
  return `${Number(match[3])} ${month} ${match[4]}:${match[5]}`;
}

function haversineMeters(a: { lat: number; lng: number }, b: { lat: number; lng: number }): number {
  const radius = 6371000;
  const fromLat = (a.lat * Math.PI) / 180;
  const toLat = (b.lat * Math.PI) / 180;
  const dLat = ((b.lat - a.lat) * Math.PI) / 180;
  const dLng = ((b.lng - a.lng) * Math.PI) / 180;
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(fromLat) * Math.cos(toLat) * Math.sin(dLng / 2) ** 2;
  return 2 * radius * Math.asin(Math.min(1, Math.sqrt(h)));
}

function fenceAtMeters(meters: number | null, limitMeters: number): GateFenceKind {
  if (meters === 0) return 'hard';
  if (meters != null && meters <= limitMeters) return 'soft';
  return 'manual';
}

/** First fix that leaves the last stop of at least 5 minutes and stays outside it. */
function lastDriveStart(fixes: StartFix[]): StartFix | null {
  let depart: StartFix | null = null;
  let index = 0;
  while (index < fixes.length) {
    const anchor = fixes[index];
    let end = index;
    while (end + 1 < fixes.length && haversineMeters(anchor, fixes[end + 1]) <= DRIVE_STOP_RADIUS_M) end += 1;
    const span = minutesApart(anchor.at, fixes[end].at);
    if (span != null && span >= DRIVE_SETTLE_MINUTES) {
      let next = end + 1;
      while (next < fixes.length && haversineMeters(anchor, fixes[next]) <= DRIVE_STOP_RADIUS_M) next += 1;
      if (next < fixes.length) depart = fixes[next];
      index = next < fixes.length ? next : fixes.length;
    } else {
      index = end + 1;
    }
  }
  return depart;
}

/** First fix after the latest run inside the winery polygon. */
function lastWineryExit(fixes: StartFix[]): StartFix | null {
  let exit: StartFix | null = null;
  let inside = false;
  for (const fix of fixes) {
    if (fix.wineryMeters == null) continue;
    const nowInside = fix.wineryMeters === 0;
    if (inside && !nowInside) exit = fix;
    inside = nowInside;
  }
  return exit;
}

function choiceFromFix(id: StartChoiceId, label: string, note: string | null, fix: StartFix, limitMeters: number): StartChoice {
  return {
    id,
    label,
    note,
    at: fix.at,
    fence: fenceAtMeters(fix.wineryMeters, limitMeters),
    vineyardMeters: fix.vineyardMeters,
  };
}

/**
 * Earlier starts for a tap made outside the winery.
 * A drive start and a winery exit within 5 minutes are one departure.
 * Returns null when GPS has neither time, so the caller keeps the plain confirm.
 */
export function startOfferFromFixes(fixes: StartFix[], limitMeters: number): StartOffer | null {
  const rows = fixes.filter((fix) => fix.at && Number.isFinite(fix.lat) && Number.isFinite(fix.lng));
  const drive = lastDriveStart(rows);
  const exit = lastWineryExit(rows);
  const choices: StartChoice[] = [];
  const sameDeparture = drive != null && exit != null && (minutesApart(drive.at, exit.at) ?? Number.POSITIVE_INFINITY) <= SAME_DEPARTURE_MINUTES;
  if (sameDeparture && drive) {
    choices.push(
      choiceFromFix(
        'drive',
        `Start when you left the winery and started driving · ${speakStamp(drive.at)}`,
        null,
        drive,
        limitMeters,
      ),
    );
  } else {
    if (drive) {
      const away = drive.wineryMeters == null || drive.wineryMeters > limitMeters;
      choices.push(
        choiceFromFix(
          'drive',
          `Start when you started driving · ${speakStamp(drive.at)}`,
          away ? 'Not at the winery' : null,
          drive,
          limitMeters,
        ),
      );
    }
    if (exit) {
      choices.push(
        choiceFromFix('winery', `Start when you left the winery fence · ${speakStamp(exit.at)}`, null, exit, limitMeters),
      );
    }
  }
  if (choices.length === 0) return null;
  choices.push({
    id: 'now',
    label: 'Start where you are now',
    note: null,
    at: null,
    fence: null,
    vineyardMeters: null,
  });
  return { message: START_AWAY_CHOICE, choices };
}

/** GPS for this truck over the last 48 hours, oldest first, with metres to this job's two fences. */
export async function readStartOffer(job: DriverJob, until: string, limitMeters: number): Promise<StartOffer | null> {
  const wineryFence = (job.winery_geo_fence || job.winery_name)?.trim() || '';
  const vineyardFence = (job.vineyard_geo_fence || job.vineyard_name)?.trim() || '';
  const imei = job.imei?.trim() || '';
  const truck = job.truck_id?.trim() || '';
  if ((!imei && !truck) || !isPhoneLocalStamp(until)) return null;
  const rows = await query<{
    gpstime_nz: string | null;
    lat: number | null;
    lng: number | null;
    winery_meters: number | null;
    vineyard_meters: number | null;
  }>(
    `WITH fixes AS (
       SELECT c.id,
              to_char(c.gpstime_nz, 'YYYY-MM-DD HH24:MI:SS') AS gpstime_nz,
              split_part(c.coordinates, ',', 1)::float8 AS lat,
              split_part(c.coordinates, ',', 2)::float8 AS lng
       FROM tbl_current_locations c
       WHERE c.coordinates ~ '${COORD}'
         AND c.gpstime_nz IS NOT NULL
         AND c.gpstime_nz <= $3::timestamp
         AND c.gpstime_nz >= $3::timestamp - interval '${START_LOOKBACK}'
         AND (
           ($1 <> '' AND btrim(c.imei) = $1)
           OR ($2 <> '' AND lower(btrim(c.truck_id)) = lower(btrim($2)))
         )
       ORDER BY c.gpstime_nz DESC, c.id DESC
       LIMIT ${START_FIX_CAP}
     )
     SELECT f.gpstime_nz,
            f.lat,
            f.lng,
            round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(f.lng, f.lat), 4326)::geography
            )) FILTER (WHERE $4 <> '' AND lower(btrim(g.fence_name)) = lower($4)))::int AS winery_meters,
            round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(g.geom), 4326)::geography,
              ST_SetSRID(ST_MakePoint(f.lng, f.lat), 4326)::geography
            )) FILTER (WHERE $5 <> '' AND lower(btrim(g.fence_name)) = lower($5)))::int AS vineyard_meters
     FROM fixes f
     LEFT JOIN tbl_geofences g
       ON g.geom IS NOT NULL
      AND (
        ($4 <> '' AND lower(btrim(g.fence_name)) = lower($4))
        OR ($5 <> '' AND lower(btrim(g.fence_name)) = lower($5))
      )
     GROUP BY f.id, f.gpstime_nz, f.lat, f.lng
     ORDER BY f.gpstime_nz ASC, f.id ASC`,
    [imei, truck, until, wineryFence, vineyardFence],
  );
  const fixes: StartFix[] = [];
  for (const row of rows) {
    const at = row.gpstime_nz?.trim() ?? '';
    const lat = Number(row.lat);
    const lng = Number(row.lng);
    if (!at || !Number.isFinite(lat) || !Number.isFinite(lng)) continue;
    fixes.push({
      at,
      lat,
      lng,
      wineryMeters: metersOf(row.winery_meters),
      vineyardMeters: metersOf(row.vineyard_meters),
    });
  }
  return startOfferFromFixes(fixes, limitMeters);
}

export type RewindChoiceId = 'fence' | 'now';

export type RewindChoice = {
  id: RewindChoiceId;
  label: string;
  note: string | null;
  /** Hard GPS clock. Empty when the choice is the tap itself. */
  at: string | null;
};

export type RewindOffer = {
  message: string;
  choices: RewindChoice[];
};

const REWIND_COPY: Record<2 | 3 | 4 | 5, { message: string; fence: string; now: string }> = {
  2: {
    message: 'You are not near the vineyard. When did you arrive?',
    fence: 'Enter the vineyard fence',
    now: 'Arrive where you are now',
  },
  3: {
    message: 'You are not near the vineyard. When did you leave?',
    fence: 'Leave the vineyard fence',
    now: 'Depart where you are now',
  },
  4: {
    message: 'You are not near the winery. When did you arrive?',
    fence: 'Enter the winery fence',
    now: 'Arrive where you are now',
  },
  5: {
    message: 'You are not near the winery. When should this job end?',
    fence: 'Leave the winery fence',
    now: 'End the job now',
  },
};

/**
 * Fence clock a late tap can wind back to.
 * The ordinary clock is the hard crossing nearest the tap, after the previous gate and before the tap.
 * Depart vineyard adds one case: Arrive vineyard was wound onto the only inside fix, so that clock
 * is both the arrival and the last point inside. The leave offered then is the first later fix
 * outside the polygon. A leave earlier than the stored arrival is left as it is.
 */
function rewindFenceClock(input: {
  step: 2 | 3 | 4 | 5;
  fixes: { at: string; meters: number | null }[];
  limitMeters: number;
  clickAt: string;
  previousAt: string;
}): string | null {
  const edge = input.step === 3 || input.step === 5 ? 'leave' : 'enter';
  const hardAt = fenceGpsAtClick(input.fixes, input.limitMeters, input.clickAt, edge).hardAt;
  if (hardAt && hardAt < input.clickAt && (!input.previousAt || hardAt > input.previousAt)) return hardAt;
  if (input.step !== 3 || !hardAt || !input.previousAt || hardAt !== input.previousAt || hardAt >= input.clickAt) return null;
  for (const fix of input.fixes) {
    const at = fix.at?.trim() ?? '';
    if (!at || fix.meters == null) continue;
    if (at <= input.previousAt || at >= input.clickAt) continue;
    if (fix.meters > 0) return at;
  }
  return null;
}

/**
 * Hard fence time to offer when a tap is outside the soft band.
 * Arrive uses the hard entrance nearest the tap. Depart and end use the hard exit nearest the tap.
 * Nothing is offered while the truck is still in or near the fence, or when that crossing is not
 * after the previous gate and before this tap.
 */
export function rewindOfferFromFixes(input: {
  step: 2 | 3 | 4 | 5;
  fixes: { at: string; meters: number | null }[];
  limitMeters: number;
  clickAt: string;
  previousAt: string;
  currentMeters: number | null;
}): RewindOffer | null {
  const near = input.currentMeters != null && input.currentMeters <= input.limitMeters;
  if (near) return null;
  const hardAt = rewindFenceClock(input);
  if (!hardAt) return null;
  const copy = REWIND_COPY[input.step];
  const away =
    input.currentMeters != null && input.currentMeters > input.limitMeters
      ? `${input.currentMeters.toLocaleString('en-NZ')} m away`
      : 'No GPS reading here';
  return {
    message: copy.message,
    choices: [
      { id: 'fence', label: `${copy.fence} · ${speakStamp(hardAt)}`, note: 'Hard GPS', at: hardAt },
      { id: 'now', label: copy.now, note: away, at: null },
    ],
  };
}

/** Hard GPS time for this gate, from the previous gate up to the tap. */
export async function readRewindOffer(
  job: DriverJob,
  step: 2 | 3 | 4 | 5,
  clickAt: string,
  currentMeters: number | null,
  limitMeters: number,
): Promise<RewindOffer | null> {
  const vineyardFence = (job.vineyard_geo_fence || job.vineyard_name)?.trim() || '';
  const wineryFence = (job.winery_geo_fence || job.winery_name)?.trim() || '';
  const fence = step === 4 || step === 5 ? wineryFence : vineyardFence;
  const previousAt =
    (step === 2 ? job.step_1_click : step === 3 ? job.step_2_click : step === 4 ? job.step_3_click : job.step_4_click)?.trim() ??
    '';
  if (!fence || !isPhoneLocalStamp(clickAt) || (!job.imei?.trim() && !job.truck_id?.trim())) return null;
  const tracks = await loadDepartureFixes([
    {
      id: job.id,
      imei: job.imei?.trim() || '',
      truck: job.truck_id?.trim() || '',
      since: previousAt,
      until: clickAt,
      vineyardFence,
      wineryFence,
    },
  ]);
  const fixes = (tracks.get(job.id) ?? []).map((row) => ({
    at: row.gpstimeNz?.trim() || '',
    meters: step === 4 || step === 5 ? row.wineryMeters : row.vineyardMeters,
  }));
  return rewindOfferFromFixes({ step, fixes, limitMeters, clickAt, previousAt, currentMeters });
}

/** Outbound metres stored at step 1, and the vineyard-fence to winery-fence return. */
export async function readJobLegs(
  job: Pick<DriverJob, 'start_vineyard_meters' | 'vineyard_geo_fence' | 'vineyard_name' | 'winery_geo_fence' | 'winery_name'>,
): Promise<JobLegs> {
  const outMeters = metersOf(job.start_vineyard_meters);
  const vineyard = (job.vineyard_geo_fence || job.vineyard_name)?.trim() || '';
  const winery = (job.winery_geo_fence || job.winery_name)?.trim() || '';
  if (!vineyard || !winery) return { outMeters, backMeters: null };
  const rows = await query<{ back_meters: number | null }>(
    `SELECT round(MIN(ST_Distance(
              ST_Transform(ST_Force2D(v.geom), 4326)::geography,
              ST_Transform(ST_Force2D(w.geom), 4326)::geography
            )))::int AS back_meters
     FROM tbl_geofences v
     JOIN tbl_geofences w ON true
     WHERE v.geom IS NOT NULL
       AND w.geom IS NOT NULL
       AND lower(btrim(v.fence_name)) = lower($1)
       AND lower(btrim(w.fence_name)) = lower($2)`,
    [vineyard, winery],
  );
  return { outMeters, backMeters: metersOf(rows[0]?.back_meters) };
}

/** Proximity for whichever of gates 2, 3, 4, or 5 is the next click. */
export async function readNextGateProximity(job: DriverJob): Promise<GateProximity | null> {
  const done = completedGateCount(job);
  const step = done === 1 ? 2 : done === 2 ? 3 : done === 3 ? 4 : done === 4 ? 5 : null;
  if (!step) return null;
  return readStepProximity(job, step);
}
