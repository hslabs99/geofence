import { NextResponse } from 'next/server';
import { currentLocationPollStatus, pollCurrentLocationsOnce } from '@/lib/current-location-poll';
import { ensureDriverServices } from '@/lib/ensure-background-services';
import { loadLiveDriverJobs } from '@/lib/live-driver-jobs';

/** GET: every driver job, including finished ones, with vineyard and winery metres. */
export async function GET() {
  try {
    const locationsWereRunning = currentLocationPollStatus().running;
    try {
      await ensureDriverServices('real-time jobs');
    } catch (err) {
      console.error('[services] real-time jobs auto-start failed', err);
    }
    // The location poll reads once as it starts. Wait for that read so this
    // look shows the truck where it is, not the fix from before the pause.
    if (!locationsWereRunning && currentLocationPollStatus().running) {
      await pollCurrentLocationsOnce();
    }
    const data = await loadLiveDriverJobs();
    return NextResponse.json(data);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
