export type DriverReadSchedule = {
  running?: boolean;
  intervalSeconds?: number;
  serverNowMs?: number;
  nextReadAtMs?: number | null;
};

/** Milliseconds until the next phone read. The server time is the TrackSolid call plus 3 seconds. */
export function driverReadWaitMs(data: DriverReadSchedule | null | undefined, receivedAt: number): number {
  const intervalMs = Math.max(5, Number(data?.intervalSeconds) || 30) * 1000;
  if (!data || data.running === false || data.nextReadAtMs == null || typeof data.serverNowMs !== 'number') {
    return 10_000;
  }
  const serverNow = data.serverNowMs + (Date.now() - receivedAt);
  const wait = data.nextReadAtMs - serverNow;
  if (!Number.isFinite(wait) || wait < 400) return 400;
  return wait;
}

/** Whole seconds until the next phone read, counted on the server clock. */
export function driverReadRemainSec(
  data: DriverReadSchedule | null | undefined,
  receivedAt: number,
  now = Date.now(),
): number | null {
  if (!data || data.running === false || data.nextReadAtMs == null || typeof data.serverNowMs !== 'number') return null;
  const serverNow = data.serverNowMs + (now - receivedAt);
  return Math.max(0, Math.ceil((data.nextReadAtMs - serverNow) / 1000));
}
