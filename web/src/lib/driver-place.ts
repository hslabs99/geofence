/** Where the truck is relative to a geofence. Safe to import from the driver phone. */

export type DriverPlaceKind = 'winery' | 'vineyard' | 'other' | 'none';
export type DriverPlaceBand = 'hard' | 'soft' | 'none';

export type DriverPlace = {
  kind: DriverPlaceKind;
  /** Fence name when the truck is in or near one. */
  name: string | null;
  /** hard is inside the polygon. soft is the buffer. none is out of every fence. */
  band: DriverPlaceBand;
};

export type PlaceAlert = {
  text: string;
  seen: boolean;
};

const OUTSIDE_FENCE = 'outside fence';
const PLACE_PREFIX = 'geodata-driver-place:';
const ALERT_PREFIX = 'geodata-driver-place-alert:';
const LEAVE_PREFIX = 'geodata-driver-winery-leave:';

export function fenceTokens(raw: string | null | undefined): string[] {
  if (!raw) return [];
  const seen = new Set<string>();
  const names: string[] = [];
  for (const part of raw.split(',')) {
    const name = part.trim();
    if (!name || name.toLowerCase() === OUTSIDE_FENCE) continue;
    const key = name.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    names.push(name);
  }
  return names;
}

export function guessFenceKind(name: string): 'winery' | 'vineyard' | null {
  if (/winery/i.test(name)) return 'winery';
  if (/vineyard|\bvines\b|\bvine\b/i.test(name)) return 'vineyard';
  return null;
}

/**
 * Hard fence wins over the soft band. A blank pair means the fence check did not run.
 * "outside fence" on both columns means the truck is out of every fence.
 */
export function resolveDriverPlace(
  hard: string | null | undefined,
  soft: string | null | undefined,
  kinds: ReadonlyMap<string, 'winery' | 'vineyard'>,
): DriverPlace | null {
  const hardKnown = hard != null && hard.trim() !== '';
  const softKnown = soft != null && soft.trim() !== '';
  if (!hardKnown && !softKnown) return null;
  const hardNames = fenceTokens(hard);
  const softNames = fenceTokens(soft);
  const band: DriverPlaceBand = hardNames.length > 0 ? 'hard' : softNames.length > 0 ? 'soft' : 'none';
  const list = band === 'hard' ? hardNames : band === 'soft' ? softNames : [];
  if (list.length === 0) return { kind: 'none', name: null, band: 'none' };
  const ranked = list.map((name) => ({
    name,
    kind: kinds.get(name.toLowerCase()) ?? guessFenceKind(name),
  }));
  const pick = ranked.find((row) => row.kind === 'winery') ?? ranked.find((row) => row.kind === 'vineyard') ?? ranked[0];
  return {
    kind: pick.kind ?? 'other',
    name: pick.name,
    band,
  };
}

export function placeIdentity(place: DriverPlace): string {
  if (place.kind === 'none' || !place.name) return 'none';
  return `${place.kind}:${place.name.trim().toLowerCase()}`;
}

/**
 * The newest rows are no longer at a winery, and the place before that streak was a winery.
 * `at` is the first row of the current streak, so one departure speaks once.
 * A leave older than notBefore stays quiet.
 */
export function wineryLeaveFromTrack(
  rowsNewestFirst: { place: DriverPlace; at: string }[],
  notBefore: string,
): { name: string; at: string } | null {
  const latest = rowsNewestFirst[0];
  if (!latest || (latest.place.kind === 'winery' && latest.place.name)) return null;
  const here = placeIdentity(latest.place);
  let leaveAt = latest.at.trim();
  for (let i = 1; i < rowsNewestFirst.length; i += 1) {
    const row = rowsNewestFirst[i];
    if (placeIdentity(row.place) === here) {
      const at = row.at.trim();
      if (at && (!leaveAt || at < leaveAt)) leaveAt = at;
      continue;
    }
    if (row.place.kind !== 'winery' || !row.place.name || !leaveAt || leaveAt < notBefore) return null;
    return { name: row.place.name, at: leaveAt };
  }
  return null;
}

/** The truck was in or near a winery, and that place is no longer the current one. */
export function leftAWinery(previous: DriverPlace, next: DriverPlace): boolean {
  if (previous.kind !== 'winery' || !previous.name) return false;
  return placeIdentity(previous) !== placeIdentity(next);
}

/** Sentence for a fence change while no job is running. */
export function placeChangeText(previous: DriverPlace, next: DriverPlace): string | null {
  if (placeIdentity(previous) === placeIdentity(next)) return null;
  const left = previous.kind !== 'none' && previous.name ? previous.name : null;
  const entered = next.kind !== 'none' && next.name ? next.name : null;
  if (left && entered) {
    return `You do not have a job running, but you have just left the ${left} and entered the ${entered}.`;
  }
  if (left) return `You do not have a job running, but you have just left the ${left}.`;
  if (entered) return `You do not have a job running, but you have just entered the ${entered}.`;
  return null;
}

export function whereText(place: DriverPlace): string {
  if (place.kind === 'none' || !place.name) return 'You are out of fence.';
  if (place.band === 'soft') return `You are near the ${place.name}.`;
  return `You are in the ${place.name}.`;
}

export function placeBadgeLetter(place: DriverPlace): 'V' | 'W' | null {
  if (place.kind === 'vineyard') return 'V';
  if (place.kind === 'winery') return 'W';
  return null;
}

function storageKey(prefix: string, who: string): string {
  return `${prefix}${who.trim().toLowerCase()}`;
}

export function readDriverPlace(who: string): DriverPlace | null {
  if (!who.trim()) return null;
  try {
    const raw = sessionStorage.getItem(storageKey(PLACE_PREFIX, who));
    if (!raw) return null;
    const parsed = JSON.parse(raw) as DriverPlace;
    if (!parsed || typeof parsed !== 'object' || typeof parsed.kind !== 'string') return null;
    return parsed;
  } catch {
    return null;
  }
}

export function writeDriverPlace(who: string, place: DriverPlace): void {
  if (!who.trim()) return;
  try {
    sessionStorage.setItem(storageKey(PLACE_PREFIX, who), JSON.stringify(place));
  } catch {
    /* the next reading compares again */
  }
}

export function readPlaceAlert(who: string): PlaceAlert | null {
  if (!who.trim()) return null;
  try {
    const raw = sessionStorage.getItem(storageKey(ALERT_PREFIX, who));
    if (!raw) return null;
    const parsed = JSON.parse(raw) as PlaceAlert;
    if (!parsed || typeof parsed.text !== 'string') return null;
    return { text: parsed.text, seen: parsed.seen === true };
  } catch {
    return null;
  }
}

export function writePlaceAlert(who: string, alert: PlaceAlert): void {
  if (!who.trim()) return;
  try {
    sessionStorage.setItem(storageKey(ALERT_PREFIX, who), JSON.stringify(alert));
  } catch {
    /* the badge still shows the current place */
  }
}

export function wineryLeaveToken(who: string): string {
  return `${LEAVE_PREFIX}${who.trim().toLowerCase()}`;
}

export function clearPlaceAlert(who: string): void {
  if (!who.trim()) return;
  try {
    sessionStorage.removeItem(storageKey(ALERT_PREFIX, who));
  } catch {
    /* sign-out still continues */
  }
}

export function clearAllDriverPlaceMemory(): void {
  try {
    const keys: string[] = [];
    for (let i = 0; i < sessionStorage.length; i += 1) {
      const key = sessionStorage.key(i);
      if (key && (key.startsWith(PLACE_PREFIX) || key.startsWith(ALERT_PREFIX) || key.startsWith(LEAVE_PREFIX))) keys.push(key);
    }
    for (const key of keys) sessionStorage.removeItem(key);
  } catch {
    /* sign-out still continues */
  }
}
