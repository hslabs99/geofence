'use client';

import { useEffect } from 'react';
import { playAlertFile } from '@/lib/gate-speech-playback';
import { gateSpeechKey, type GateSpeechKey } from '@/lib/gate-speech-scenarios';

/**
 * Plays the fence alert that the truck's GPS has just raised, on the open job screen.
 * The server has already put the chimes and the speech into one file.
 * This loops that file the saved number of times, with the saved pause between loops.
 * A red reminder to head for the winery stays silent.
 */
export default function GateSpeechPlayer({
  step,
  alert,
  remind = false,
  speechKey,
}: {
  step?: 2 | 3 | 4 | 5 | null;
  alert?: 'yellow' | 'red' | null;
  remind?: boolean;
  /** A gate alert that is not one of the job steps, such as leaving a winery with no job running. */
  speechKey?: GateSpeechKey;
}) {
  const key = speechKey ?? gateSpeechKey(step, alert, remind);

  useEffect(() => {
    if (!key) return;
    let stopped = false;
    let playing: { stop: () => void } | null = null;
    let timer = 0;
    let played = 0;

    const playOnce = (times: number, gapMs: number) => {
      if (stopped || played >= times) return;
      played += 1;
      playing = playAlertFile(`/api/gate-speech/${key}?t=${Date.now()}`, {
        onEnded: () => {
          if (stopped || played >= times) return;
          timer = window.setTimeout(() => playOnce(times, gapMs), gapMs);
        },
      });
    };

    const start = async () => {
      try {
        const res = await fetch(`/api/gate-speech/chime?key=${encodeURIComponent(key)}`, { cache: 'no-store' });
        const data = (await res.json()) as { play?: unknown; playCount?: unknown; gapSeconds?: unknown };
        if (!res.ok || stopped || data.play !== true) return;
        const times = typeof data.playCount === 'number' && data.playCount >= 1 ? Math.floor(data.playCount) : 1;
        const gapMs = typeof data.gapSeconds === 'number' && data.gapSeconds >= 0 ? data.gapSeconds * 1000 : 30_000;
        playOnce(times, gapMs);
      } catch {
        /* A missed fetch does not keep retrying. The next GPS change can play it. */
      }
    };

    void start();

    return () => {
      stopped = true;
      window.clearTimeout(timer);
      playing?.stop();
    };
  }, [key]);

  return null;
}
