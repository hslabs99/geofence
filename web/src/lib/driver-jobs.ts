/** Driver phone app gates. Staff screens do not import this. */

export const DRIVER_GATES = [
  { step: 1, key: 'step_1_click', title: 'Start job' },
  { step: 2, key: 'step_2_click', title: 'Arrive vineyard' },
  { step: 3, key: 'step_3_click', title: 'Depart vineyard' },
  { step: 4, key: 'step_4_click', title: 'Arrive winery' },
  { step: 5, key: 'step_5_click', title: 'End job' },
] as const;

export type DriverGateKey = (typeof DRIVER_GATES)[number]['key'];

export type DriverJob = {
  id: number;
  job_id: string;
  /** VWork customer. The client on the live job header. */
  company_name: string | null;
  /** VWork group name. */
  group_name: string | null;
  /** VWork template name. Empty on a manual job. */
  template: string | null;
  truck_id: string | null;
  imei: string | null;
  driver: string | null;
  planned_start_time: string | null;
  winery_name: string | null;
  vineyard_name: string | null;
  winery_geo_fence: string | null;
  vineyard_geo_fence: string | null;
  step_0_click: string | null;
  step_1_click: string | null;
  /** True when step 1 was confirmed away from the winery. There is no winery-exit fence for that start. */
  step_1_manual: boolean | null;
  /** hard or soft when the start fix was in or near the winery. manual when it was not. */
  step_1_fence: GateFenceKind | null;
  /** Metres from the GPS fix at step 1 to the vineyard fence. Empty before the job starts, or when that fix is missing. */
  start_vineyard_meters: number | null;
  /** Last GPS clock at or before a manual start. Verbatim, same digits as gpstime_nz. */
  step_1_away_gps: string | null;
  /** Metres from that GPS fix to the winery fence. */
  step_1_away_meters: number | null;
  truck_rego: string | null;
  trailer_rego: string | null;
  /** Name typed at step 0. The truck keeps its registrations; the next job asks for a name again. */
  confirmed_driver: string | null;
  step_2_click: string | null;
  step_3_click: string | null;
  step_4_click: string | null;
  step_5_click: string | null;
  /** True when the driver confirmed the click from outside the soft fence. */
  step_2_manual: boolean | null;
  step_3_manual: boolean | null;
  step_4_manual: boolean | null;
  step_5_manual: boolean | null;
  /** Fence the truck was in when the driver tapped: hard, soft, or manual. */
  step_2_fence: GateFenceKind | null;
  step_3_fence: GateFenceKind | null;
  step_4_fence: GateFenceKind | null;
  /**
   * End job. Hard when the tap is wound back to the hard fence, or the truck is inside it.
   * Soft in the band. Manual outside the band.
   */
  step_5_fence: GateFenceKind | null;
  /** Last GPS clock still inside the winery polygon. Verbatim. Empty until that leave has happened. */
  step_5_hard_gps: string | null;
  /** GPS clock for the soft-band crossing nearest this tap. Verbatim, same digits as gpstime_nz. */
  step_2_soft_gps: string | null;
  step_2_hard_gps: string | null;
  step_3_soft_gps: string | null;
  step_3_hard_gps: string | null;
  step_4_soft_gps: string | null;
  step_4_hard_gps: string | null;
  /** Last GPS clock at or before a manual vineyard arrival. */
  step_2_away_gps: string | null;
  /** Metres from that GPS fix to the vineyard fence. */
  step_2_away_meters: number | null;
  /** Last GPS clock at or before a manual vineyard departure. */
  step_3_away_gps: string | null;
  step_3_away_meters: number | null;
  /** Last GPS clock at or before a manual winery arrival. */
  step_4_away_gps: string | null;
  /** Metres from that GPS fix to the winery fence. */
  step_4_away_meters: number | null;
  /** Pathway for this job: delegat or others. API jobs take it from the feed. A manual job chooses it when created. */
  vwork_account: string | null;
  /** Field docket number. Delegat jobs, any time before End job. */
  field_docket_number: string | null;
  /** Yes or No. Entered any time before End job. */
  final_load: string | null;
  /** Yes or No. Entered any time before End job. */
  contains_mog: string | null;
  weighbridge_weight: string | null;
  /** True when a weighbridge docket photo is stored. The photo bytes are not in this row. */
  has_weighbridge_photo: boolean | null;
  /** Driver who has this job open. Empty once they close it or end it. */
  opened_by: string | null;
  /** VWork custom fields that are not their own columns. JSON object of name to value. */
  custom_fields: string | null;
  /** Names switched on for this template in driver app settings. Attached by the job APIs. */
  customFieldNames?: string[];
};

export const DRIVER_JOB_COLUMNS = `
  id,
  job_id,
  company_name,
  group_name,
  template,
  truck_id,
  imei,
  driver,
  to_char(planned_start_time, 'YYYY-MM-DD HH24:MI:SS') AS planned_start_time,
  winery_name,
  vineyard_name,
  winery_geo_fence,
  vineyard_geo_fence,
  to_char(step_0_click, 'YYYY-MM-DD HH24:MI:SS') AS step_0_click,
  to_char(step_1_click, 'YYYY-MM-DD HH24:MI:SS') AS step_1_click,
  step_1_manual,
  step_1_fence,
  start_vineyard_meters,
  to_char(step_1_away_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_1_away_gps,
  step_1_away_meters,
  truck_rego,
  trailer_rego,
  confirmed_driver,
  to_char(step_2_click, 'YYYY-MM-DD HH24:MI:SS') AS step_2_click,
  to_char(step_3_click, 'YYYY-MM-DD HH24:MI:SS') AS step_3_click,
  to_char(step_4_click, 'YYYY-MM-DD HH24:MI:SS') AS step_4_click,
  to_char(step_5_click, 'YYYY-MM-DD HH24:MI:SS') AS step_5_click,
  step_2_manual,
  step_3_manual,
  step_4_manual,
  step_5_manual,
  step_2_fence,
  step_3_fence,
  step_4_fence,
  step_5_fence,
  to_char(step_2_soft_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_2_soft_gps,
  to_char(step_2_hard_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_2_hard_gps,
  to_char(step_3_soft_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_3_soft_gps,
  to_char(step_3_hard_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_3_hard_gps,
  to_char(step_4_soft_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_4_soft_gps,
  to_char(step_4_hard_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_4_hard_gps,
  to_char(step_5_hard_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_5_hard_gps,
  to_char(step_2_away_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_2_away_gps,
  step_2_away_meters,
  to_char(step_3_away_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_3_away_gps,
  step_3_away_meters,
  to_char(step_4_away_gps, 'YYYY-MM-DD HH24:MI:SS') AS step_4_away_gps,
  step_4_away_meters,
  vwork_account,
  field_docket_number,
  final_load,
  contains_mog,
  weighbridge_weight,
  (weighbridge_photo IS NOT NULL) AS has_weighbridge_photo,
  opened_by,
  custom_fields
`;

/** The driver key stored in opened_by. Email when the sign-in has one. */
export function driverOpenKey(input: {
  email?: string | null;
  driverName?: string | null;
  surname?: string | null;
}): string {
  const email = input.email?.trim().toLowerCase() ?? '';
  if (email) return email;
  return [input.driverName, input.surname]
    .map((part) => part?.trim() ?? '')
    .filter(Boolean)
    .join(' ')
    .toLowerCase();
}

/** Where the truck was when the driver tapped a fence gate. */
export type GateFenceKind = 'hard' | 'soft' | 'manual';

/**
 * Hard is inside the polygon. Soft is outside it but inside the confirm band.
 * Manual is outside that band, or there is no GPS fix. A vineyard departure that
 * already crossed the polygon stays hard even when the tap itself is past the band.
 */
export function gateFenceKind(input: {
  step: 2 | 3 | 4;
  meters: number | null;
  beenInside: boolean;
  limitMeters: number;
}): GateFenceKind {
  if (input.meters === 0) return 'hard';
  if (input.meters != null && input.meters <= input.limitMeters) return 'soft';
  if (input.step === 3 && input.beenInside) return 'hard';
  return 'manual';
}

/** Where End job was tapped. A fence wind-back does not use this; that exit is hard. */
export function endJobFenceKind(meters: number | null, limitMeters: number): GateFenceKind {
  if (meters === 0) return 'hard';
  if (meters != null && meters <= limitMeters) return 'soft';
  return 'manual';
}

function storedFence(value: string | null | undefined): GateFenceKind | null {
  if (value === 'hard' || value === 'soft' || value === 'manual') return value;
  return null;
}

/** Stored fence for a completed gate. Null on steps that are not a fence tap. */
export function gateFence(
  job: Pick<DriverJob, 'step_1_fence' | 'step_2_fence' | 'step_3_fence' | 'step_4_fence' | 'step_5_fence'>,
  step: number,
): GateFenceKind | null {
  if (step === 1) return storedFence(job.step_1_fence);
  if (step === 2) return storedFence(job.step_2_fence);
  if (step === 3) return storedFence(job.step_3_fence);
  if (step === 4) return storedFence(job.step_4_fence);
  if (step === 5) return storedFence(job.step_5_fence);
  return null;
}

/**
 * Hard, soft, or manual for a fence tap.
 * Older rows with no stored fence still count a manual confirm as manual.
 */
export function gateActivity(
  job: Pick<
    DriverJob,
    | 'step_1_manual'
    | 'step_1_fence'
    | 'step_2_manual'
    | 'step_3_manual'
    | 'step_4_manual'
    | 'step_5_manual'
    | 'step_2_fence'
    | 'step_3_fence'
    | 'step_4_fence'
    | 'step_5_fence'
  >,
  step: number,
): GateFenceKind | null {
  // A start inside or near the winery is a normal tap. Only an away start is marked manual, and it has no fence time.
  if (step === 1) {
    if (job.step_1_manual === true || job.step_1_fence === 'manual') return 'manual';
    return null;
  }
  const stored = gateFence(job, step);
  if (stored) return stored;
  if (step === 2 && job.step_2_manual === true) return 'manual';
  if (step === 3 && job.step_3_manual === true) return 'manual';
  if (step === 4 && job.step_4_manual === true) return 'manual';
  if (step === 5 && job.step_5_manual === true) return 'manual';
  return null;
}

/**
 * Hard-fence leave that is a different clock from the End job tap.
 * Empty when the tap itself was wound back onto that leave, or the leave has not happened yet.
 */
export function endJobLeaveClock(job: { step_5_click?: string | null; step_5_hard_gps?: string | null }): string | null {
  const leave = job.step_5_hard_gps?.trim() || '';
  const click = job.step_5_click?.trim() || '';
  if (!leave || leave === click) return null;
  return leave;
}

/** Step 0 is saved. Step 1 stays locked until this is true. */
export function jobDetailsConfirmed(job: { step_0_click?: string | null }): boolean {
  return Boolean(job.step_0_click?.trim());
}

export type MetersFix = { at: string; meters: number | null };

/**
 * GPS times for the soft band and the hard polygon nearest this tap.
 * Enter keeps the first sample inside. Leave keeps the last sample still inside.
 */
export function fenceGpsAtClick(
  fixes: MetersFix[],
  limitMeters: number,
  clickAt: string,
  edge: 'enter' | 'leave',
): { softAt: string | null; hardAt: string | null } {
  const soft: string[] = [];
  const hard: string[] = [];
  let prevSoft = false;
  let prevHard = false;
  let prevAt: string | null = null;
  for (const fix of fixes) {
    const at = fix.at?.trim() ?? '';
    if (!at || fix.meters == null) continue;
    const inSoft = fix.meters <= limitMeters;
    const inHard = fix.meters === 0;
    if (edge === 'enter') {
      if (inSoft && !prevSoft) soft.push(at);
      if (inHard && !prevHard) hard.push(at);
    } else if (prevAt) {
      if (!inSoft && prevSoft) soft.push(prevAt);
      if (!inHard && prevHard) hard.push(prevAt);
    }
    prevSoft = inSoft;
    prevHard = inHard;
    prevAt = at;
  }
  return { softAt: closestStamp(soft, clickAt), hardAt: closestStamp(hard, clickAt) };
}

function closestStamp(stamps: string[], clickAt: string): string | null {
  const click = stampUtcMs(clickAt);
  let best: string | null = null;
  let bestDist = Number.POSITIVE_INFINITY;
  for (const stamp of stamps) {
    const ms = stampUtcMs(stamp);
    if (ms == null || click == null) continue;
    const dist = Math.abs(ms - click);
    if (dist < bestDist) {
      best = stamp;
      bestDist = dist;
    }
  }
  return best ?? stamps[0] ?? null;
}

type FenceGpsJob = Pick<
  DriverJob,
  | 'step_1_click'
  | 'step_1_manual'
  | 'step_1_fence'
  | 'step_2_click'
  | 'step_3_click'
  | 'step_4_click'
  | 'step_2_manual'
  | 'step_3_manual'
  | 'step_4_manual'
  | 'step_2_fence'
  | 'step_3_fence'
  | 'step_4_fence'
  | 'step_2_soft_gps'
  | 'step_2_hard_gps'
  | 'step_3_soft_gps'
  | 'step_3_hard_gps'
  | 'step_4_soft_gps'
  | 'step_4_hard_gps'
  | 'step_5_click'
  | 'step_5_manual'
  | 'step_5_fence'
  | 'step_5_hard_gps'
  | 'step_1_away_gps'
  | 'step_1_away_meters'
  | 'step_2_away_gps'
  | 'step_2_away_meters'
  | 'step_3_away_gps'
  | 'step_3_away_meters'
  | 'step_4_away_gps'
  | 'step_4_away_meters'
>;

function gpsStamp(job: FenceGpsJob, step: number, edge: 'soft' | 'hard'): string | null {
  const value =
    step === 2
      ? edge === 'soft'
        ? job.step_2_soft_gps
        : job.step_2_hard_gps
      : step === 3
        ? edge === 'soft'
          ? job.step_3_soft_gps
          : job.step_3_hard_gps
        : step === 4
          ? edge === 'soft'
            ? job.step_4_soft_gps
            : job.step_4_hard_gps
          : step === 5 && edge === 'hard'
            ? job.step_5_hard_gps
            : null;
  const stamp = value?.trim() ?? '';
  return stamp || null;
}

/** GPS clock shown under a hard or soft gate. The circle itself stays the button time. */
export function gateShownGps(job: FenceGpsJob, step: number): string | null {
  const kind = gateActivity(job, step);
  if (kind !== 'hard' && kind !== 'soft') return null;
  return gpsStamp(job, step, kind);
}

function gapSentence(earlierName: string, earlier: string, laterName: string, later: string): string | null {
  const forward = minutesBetween(earlier, later);
  if (forward === 0) return `${earlierName} and ${laterName} are the same minute`;
  if (forward != null) {
    const mins = forward === 1 ? '1 min' : `${forward} min`;
    return `${laterName} is ${mins} after ${earlierName}`;
  }
  const back = minutesBetween(later, earlier);
  if (back === 0) return `${earlierName} and ${laterName} are the same minute`;
  if (back != null) {
    const mins = back === 1 ? '1 min' : `${back} min`;
    return `${earlierName} is ${mins} after ${laterName}`;
  }
  return null;
}

export type GateFenceFacts = {
  kind: GateFenceKind;
  /** Verbatim button stamp, or --:-- when the tap has no clock. */
  button: string;
  soft: string | null;
  hard: string | null;
  verb: 'Entered' | 'Left' | null;
  /** Capitalised gap between the soft stamp and the hard stamp. */
  fenceGap: string | null;
  /** Capitalised gap between the button stamp and the GPS stamp shown on the gate. */
  buttonGap: string | null;
  /** Last GPS clock at or before a manual tap. Verbatim. */
  awayGps: string | null;
  /** How far that fix was from the target fence, or null when the distance was not stored. */
  awayLabel: string | null;
  note: string | null;
};

function awayDistance(meters: number, place: 'vineyard' | 'winery'): string {
  if (meters === 0) return `At the ${place} fence`;
  const shown = meters.toLocaleString('en-NZ');
  const unit = meters === 1 ? 'metre' : 'metres';
  return `${shown} ${unit} from the ${place} fence`;
}

function awaySnapshot(
  job: FenceGpsJob,
  step: number,
): { gps: string | null; label: string | null } {
  const place = step === 2 || step === 3 ? 'vineyard' : 'winery';
  const gps =
    step === 1
      ? job.step_1_away_gps
      : step === 2
        ? job.step_2_away_gps
        : step === 3
          ? job.step_3_away_gps
          : step === 4
            ? job.step_4_away_gps
            : null;
  const meters =
    step === 1
      ? job.step_1_away_meters
      : step === 2
        ? job.step_2_away_meters
        : step === 3
          ? job.step_3_away_meters
          : step === 4
            ? job.step_4_away_meters
            : null;
  const stamp = gps?.trim() || null;
  const distance = meters == null || !Number.isFinite(Number(meters)) ? null : awayDistance(Math.round(Number(meters)), place);
  return { gps: stamp, label: distance };
}

function capitalSentence(sentence: string | null): string | null {
  if (!sentence) return null;
  return sentence.charAt(0).toUpperCase() + sentence.slice(1);
}

/** Button time, soft GPS, hard GPS, and the gap between them. Null when this gate has no fence story. */
export function gateFenceFacts(job: FenceGpsJob, step: number): GateFenceFacts | null {
  const kind = gateActivity(job, step);
  if (step === 1 && kind === 'manual') {
    const away = awaySnapshot(job, 1);
    return {
      kind,
      button: job.step_1_click?.trim() || '--:--',
      soft: null,
      hard: null,
      verb: null,
      fenceGap: null,
      buttonGap: null,
      awayGps: away.gps,
      awayLabel: away.label,
      note: away.label
        ? `Started away from the winery. ${away.label}. The trip to the vineyard is measured from this location.`
        : 'Started away from the winery. The trip to the vineyard is measured from this location.',
    };
  }
  if (step === 5 && kind) {
    const click = job.step_5_click?.trim() || '';
    const hard = job.step_5_hard_gps?.trim() || null;
    const later = Boolean(hard && click && hard > click);
    return {
      kind,
      button: click || '--:--',
      soft: null,
      hard,
      verb: 'Left',
      fenceGap: null,
      buttonGap: hard && click ? capitalSentence(gapSentence('the button', click, 'the hard fence', hard)) : null,
      awayGps: null,
      awayLabel: null,
      note: hard
        ? later
          ? `Left the hard fence at ${hard}, after the job was ended.`
          : null
        : 'The hard-fence leave is stored when the truck is outside the winery. It can be after End job.',
    };
  }
  if (kind == null || (step !== 2 && step !== 3 && step !== 4)) return null;
  const clickKey = step === 2 ? 'step_2_click' : step === 3 ? 'step_3_click' : 'step_4_click';
  const click = job[clickKey]?.trim() || '';
  const button = click || '--:--';
  if (kind === 'manual') {
    const away = awaySnapshot(job, step);
    return {
      kind,
      button,
      soft: null,
      hard: null,
      verb: null,
      fenceGap: null,
      buttonGap: null,
      awayGps: away.gps,
      awayLabel: away.label,
      note: away.label
        ? `Outside the soft fence. ${away.label}.`
        : 'Outside the soft fence, so there is no GPS fence time.',
    };
  }
  const soft = gpsStamp(job, step, 'soft');
  const hard = gpsStamp(job, step, 'hard');
  const shown = kind === 'hard' ? hard : soft;
  return {
    kind,
    button,
    soft,
    hard,
    verb: step === 3 ? 'Left' : 'Entered',
    fenceGap: soft && hard ? capitalSentence(gapSentence('the soft fence', soft, 'the hard fence', hard)) : null,
    buttonGap: shown && click ? capitalSentence(gapSentence('the button', click, 'the GPS', shown)) : null,
    awayGps: null,
    awayLabel: null,
    note: null,
  };
}

/** Soft and hard fence clocks for one place. The live track and the job summary share these. */
export type GateSummaryTimes = {
  softAt: string | null;
  hardAt: string | null;
};

/** Fence crossings the GPS track has already made, including gates the driver has not tapped. */
export type GateSummaryTrack = {
  vineyardEnter: GateSummaryTimes;
  vineyardLeave: GateSummaryTimes;
  wineryEnter: GateSummaryTimes;
  wineryLeave: GateSummaryTimes;
};

export type GateSummaryMoment = {
  event: string;
  /** HH:MM:SS from the stored clock. The date is not shown. */
  time: string;
};

/** One gate on the real-time job summary. Final is the time sent on to analytics. */
export type GateJobSummary = {
  step: number;
  title: string;
  gps: GateSummaryMoment[];
  /** Empty when the driver has not tapped this gate. */
  driver: GateSummaryMoment | null;
  /** HH:MM:SS sent to analytics. Empty until the gate is recorded. */
  finalTime: string | null;
  /** Which clock Final uses. Empty until the gate is recorded. */
  using: 'gps' | 'tap' | null;
};

const REWIND_FENCE_LABELS = [
  'Enter the vineyard fence',
  'Leave the vineyard fence',
  'Enter the winery fence',
  'Leave the winery fence',
];

const SELECTED_NOW_LABELS = [
  'Arrive where you are now',
  'Depart where you are now',
  'End the job now',
  'Start where you are now',
];

const GPS_START_LABELS = ['Start when you left the winery', 'Start when you started driving'];

export type GateChoiceEvent = {
  at: string;
  kind: string;
  title: string;
  detail: string | null;
};

/** The click note that records a wind-back or a tap of now. Declines are ignored. */
export function gateChoiceDetail(events: GateChoiceEvent[], step: number, storedAt: string | null): string | null {
  const rows = events.filter((event) => event.kind === 'click' && event.title.startsWith(`Step ${step} ·`));
  const chosen = rows.find((event) => /Tapped \d{4}-\d{2}-\d{2}/.test(event.detail ?? ''));
  if (chosen?.detail?.trim()) return chosen.detail.trim();
  const same = storedAt ? rows.find((event) => event.at.trim() === storedAt) : null;
  return same?.detail?.trim() || null;
}

type GateElection = 'fence' | 'now' | 'gps-start' | null;

function electionFromDetail(detail: string | null): GateElection {
  if (!detail) return null;
  if (REWIND_FENCE_LABELS.some((label) => detail.includes(label))) return 'fence';
  if (SELECTED_NOW_LABELS.some((label) => detail.includes(label))) return 'now';
  if (GPS_START_LABELS.some((label) => detail.includes(label))) return 'gps-start';
  return null;
}

function tapFromDetail(detail: string | null): string | null {
  const match = detail?.match(/Tapped (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})/);
  return match?.[1] ?? null;
}

function storedClick(job: FenceGpsJob, step: number): string | null {
  const gate = DRIVER_GATES.find((item) => item.step === step);
  if (!gate) return null;
  const value = job[gate.key];
  const stamp = value?.trim() ?? '';
  return stamp || null;
}

/** HH:MM:SS from a stored clock. The date stays off the summary. */
function clockOnly(stamp: string | null | undefined): string | null {
  const match = stamp?.match(/(\d{2}:\d{2}:\d{2})/);
  return match?.[1] ?? null;
}

function moment(event: string, stamp: string | null | undefined): GateSummaryMoment | null {
  const time = clockOnly(stamp);
  if (!time) return null;
  return { event, time };
}

function fenceMoments(times: GateSummaryTimes | null | undefined, softEvent: string, hardEvent: string): GateSummaryMoment[] {
  const rows: GateSummaryMoment[] = [];
  const soft = moment(softEvent, times?.softAt);
  const hard = moment(hardEvent, times?.hardAt);
  if (soft) rows.push(soft);
  if (hard) rows.push(hard);
  return rows;
}

function storedFenceTimes(job: FenceGpsJob, step: number): GateSummaryTimes {
  if (step === 2) return { softAt: job.step_2_soft_gps, hardAt: job.step_2_hard_gps };
  if (step === 3) return { softAt: job.step_3_soft_gps, hardAt: job.step_3_hard_gps };
  if (step === 4) return { softAt: job.step_4_soft_gps, hardAt: job.step_4_hard_gps };
  if (step === 5) return { softAt: null, hardAt: job.step_5_hard_gps };
  return { softAt: null, hardAt: null };
}

function crossingTimes(job: FenceGpsJob, step: number, track: GateSummaryTrack | null): GateSummaryTimes {
  const stored = storedFenceTimes(job, step);
  const fromTrack =
    step === 2 ? track?.vineyardEnter : step === 3 ? track?.vineyardLeave : step === 4 ? track?.wineryEnter : step === 5 ? track?.wineryLeave : null;
  // A saved gate keeps the fence clocks stored with that tap. A gate the driver has not
  // tapped yet still shows the crossing the live track has already seen.
  if (storedClick(job, step) && (stored.softAt || stored.hardAt)) return stored;
  if (fromTrack?.softAt || fromTrack?.hardAt) return fromTrack;
  return stored;
}

function gpsMoments(job: FenceGpsJob, step: number, detail: string | null, track: GateSummaryTrack | null): GateSummaryMoment[] {
  const click = storedClick(job, step);
  if (step === 1) {
    if (detail?.includes('left the winery')) {
      const left = moment('Left winery', click);
      return left ? [left] : [];
    }
    if (detail?.includes('started driving')) {
      const drive = moment('Started driving', click);
      return drive ? [drive] : [];
    }
    const fence = gateFence(job, 1);
    if (fence === 'hard') {
      const hard = moment('Hard fence', click);
      return hard ? [hard] : [];
    }
    if (fence === 'soft') {
      const soft = moment('Soft fence', click);
      return soft ? [soft] : [];
    }
    return [];
  }
  const times = crossingTimes(job, step, track);
  if (step === 5) {
    const hard = moment('Hard fence', times.hardAt);
    return hard ? [hard] : [];
  }
  return fenceMoments(times, 'Soft fence', 'Hard fence');
}

function tapIsAfterLeave(tap: string, times: GateSummaryTimes): boolean {
  const marks = [times.softAt, times.hardAt].map((stamp) => stamp?.trim() || '').filter(Boolean);
  if (!tap || marks.length === 0) return false;
  return marks.every((stamp) => stamp < tap);
}

function driverMoment(
  job: FenceGpsJob,
  step: number,
  election: GateElection,
  detail: string | null,
  track: GateSummaryTrack | null,
): GateSummaryMoment | null {
  const click = storedClick(job, step);
  if (!click) return null;
  const tapStamp = tapFromDetail(detail) ?? click;
  const time = clockOnly(tapStamp);
  if (!time) return null;
  if (election === 'fence' || election === 'gps-start') return { event: 'Windback tap', time };
  if (election === 'now') return { event: 'Now', time };
  const leave = step === 3 || step === 5 ? crossingTimes(job, step, track) : null;
  if (leave && tapIsAfterLeave(tapStamp, leave)) return { event: 'Outside', time };
  const facts = gateFenceFacts(job, step);
  if (facts?.kind === 'manual' || (step === 1 && gateFence(job, 1) === 'manual')) {
    return { event: facts?.awayGps || job.step_1_away_gps ? 'Outside' : 'No GPS', time };
  }
  if (facts?.kind === 'soft' || (step === 1 && gateFence(job, 1) === 'soft')) return { event: 'Soft fence', time };
  if (facts?.kind === 'hard' || (step === 1 && gateFence(job, 1) === 'hard')) return { event: 'Hard fence', time };
  return { event: 'Tap', time };
}

/**
 * GPS fence crossings, the driver's tap, and the time analytics will keep.
 * A gate the driver has not tapped still shows a fence the truck has already crossed.
 * Wind-back is taken from the job log. A stored hard flag is not treated as the truck
 * still being inside when the tap is after the fence leave.
 */
export function gateJobSummaries(
  job: FenceGpsJob,
  choiceByStep?: ReadonlyMap<number, string | null> | null,
  track?: GateSummaryTrack | null,
): GateJobSummary[] {
  return DRIVER_GATES.map((gate) => {
    const click = storedClick(job, gate.step);
    const detail = choiceByStep?.get(gate.step) ?? null;
    const election = electionFromDetail(detail);
    const gps = gpsMoments(job, gate.step, detail, track ?? null);
    const finalTime = clockOnly(click);
    const usingGps = Boolean(finalTime && gps.some((row) => row.time === finalTime));
    return {
      step: gate.step,
      title: gate.title,
      gps,
      driver: driverMoment(job, gate.step, election, detail, track ?? null),
      finalTime,
      using: finalTime ? (usingGps ? 'gps' : 'tap') : null,
    };
  });
}

/** Hover text: button time, soft GPS, hard GPS, and the gap between them. */
export function gateFenceHover(job: FenceGpsJob, step: number): string | null {
  const facts = gateFenceFacts(job, step);
  if (!facts) return null;
  if (facts.kind === 'manual') {
    const gps = facts.awayGps ? ` Last GPS ${facts.awayGps}.` : '';
    return `Button ${facts.button}.${gps} ${facts.note}`;
  }
  const verb = facts.verb ?? 'Entered';
  const parts = [
    `Button ${facts.button}`,
    facts.soft ? `${verb} the soft fence ${facts.soft}` : 'No soft fence time',
    facts.hard ? `${verb} the hard fence ${facts.hard}` : 'No hard fence time',
  ];
  if (facts.fenceGap) parts.push(facts.fenceGap);
  if (facts.buttonGap) parts.push(facts.buttonGap);
  return `${parts.join('. ')}.`;
}

/** The driver tapped this gate from outside the soft fence. */
export function gateManual(
  job: Pick<
    DriverJob,
    | 'step_1_manual'
    | 'step_1_fence'
    | 'step_2_manual'
    | 'step_3_manual'
    | 'step_4_manual'
    | 'step_5_manual'
    | 'step_2_fence'
    | 'step_3_fence'
    | 'step_4_fence'
    | 'step_5_fence'
  >,
  step: number,
): boolean {
  return gateActivity(job, step) === 'manual';
}

/** The two road lengths. Out is frozen at job start. Back is the gap between the two fences. */
export type JobLegs = {
  outMeters: number | null;
  backMeters: number | null;
};

export type TruckLoad = 'empty' | 'half' | 'full';

/** Truck on the gate strip after a step is passed, until the job is finished. */
export function truckStage(done: number): { label: string; load: TruckLoad } | null {
  if (done === 1) return { label: 'To\nVineyard', load: 'empty' };
  if (done === 2) return { label: 'Loading', load: 'half' };
  if (done === 3) return { label: 'To\nWinery', load: 'full' };
  if (done === 4) return { label: 'Unloading', load: 'empty' };
  return null;
}

/**
 * Whole minutes from an earlier stamp to a later one.
 * Both values are the stored clock strings; the difference is not timezone-shifted.
 * Returns null when either stamp is missing or the later stamp is earlier.
 */
export function minutesBetween(earlier: string | null | undefined, later: string | null | undefined): number | null {
  const start = stampUtcMs(earlier);
  const end = stampUtcMs(later);
  if (start == null || end == null) return null;
  const delta = end - start;
  if (delta < 0) return null;
  return Math.round(delta / 60000);
}

/** Whole seconds from an earlier stamp to a later one. Same verbatim clock math as minutesBetween. */
export function secondsBetween(earlier: string | null | undefined, later: string | null | undefined): number | null {
  const start = stampUtcMs(earlier);
  const end = stampUtcMs(later);
  if (start == null || end == null) return null;
  const delta = end - start;
  if (delta < 0) return null;
  return Math.round(delta / 1000);
}

/** Parse YYYY-MM-DD HH:MM:SS as calendar numbers. Difference math uses UTC fields so the clock is not shifted. */
function stampUtcMs(stamp: string | null | undefined): number | null {
  if (stamp == null) return null;
  const match = String(stamp).trim().match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})/);
  if (!match) return null;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  return Date.UTC(year, month - 1, day, hour, minute, second);
}

/**
 * After leaving the vineyard (step 3), winery ETA is that time plus the vineyard trip (step 2 − step 1).
 * Returns HH:MM, or dd/mm HH:MM when the estimate falls on another day.
 */
export function wineryArrivalEta(job: Pick<DriverJob, 'step_1_click' | 'step_2_click' | 'step_3_click'>): string | null {
  const started = stampUtcMs(job.step_1_click);
  const atVineyard = stampUtcMs(job.step_2_click);
  const departed = stampUtcMs(job.step_3_click);
  if (started == null || atVineyard == null || departed == null) return null;
  const travelMs = atVineyard - started;
  if (travelMs < 0) return null;
  const eta = new Date(departed + travelMs);
  const pad = (n: number) => String(n).padStart(2, '0');
  const clock = `${pad(eta.getUTCHours())}:${pad(eta.getUTCMinutes())}`;
  const departDay = String(job.step_3_click).trim().slice(0, 10);
  const etaDay = `${eta.getUTCFullYear()}-${pad(eta.getUTCMonth() + 1)}-${pad(eta.getUTCDate())}`;
  if (etaDay !== departDay) return `${pad(eta.getUTCDate())}/${pad(eta.getUTCMonth() + 1)} ${clock}`;
  return clock;
}

/** How many gates are done in order, stopping at the first gap. */
export function completedGateCount(job: Pick<DriverJob, DriverGateKey>): number {
  let n = 0;
  for (const gate of DRIVER_GATES) {
    const value = job[gate.key];
    if (value == null || String(value).trim() === '') break;
    n += 1;
  }
  return n;
}

/** HH:MM from a stored timestamp string. Pending gates show --:--. */
export function gateClock(stamp: string | null | undefined): string {
  if (stamp == null) return '--:--';
  const match = String(stamp).match(/(\d{2}):(\d{2})/);
  return match ? `${match[1]}:${match[2]}` : '--:--';
}

const GATE_WEEKDAYS = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'] as const;
const GATE_MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'] as const;

/**
 * Weekday and calendar date from a stored timestamp, for the step 1 marker.
 * The date is the digits in the string. Nothing is shifted into another timezone.
 */
export function gateStartDate(stamp: string | null | undefined): string | null {
  if (stamp == null) return null;
  const match = String(stamp).trim().match(/^(\d{4})-(\d{2})-(\d{2})/);
  if (!match) return null;
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (month < 1 || month > 12 || day < 1 || day > 31) return null;
  const weekday = GATE_WEEKDAYS[new Date(Date.UTC(Number(match[1]), month - 1, day)).getUTCDay()];
  return `${weekday} ${day} ${GATE_MONTHS[month - 1]}`;
}

/**
 * Clock time on the phone, as a literal string. Uses local calendar fields, not UTC conversion.
 */
export function phoneLocalStamp(now = new Date()): string {
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())} ${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
}

const STAMP = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/;

export function isPhoneLocalStamp(value: string): boolean {
  return STAMP.test(value);
}
