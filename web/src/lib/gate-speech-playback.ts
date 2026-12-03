type AudioNav = Navigator & { audioSession?: { type: string } };

function alertSession() {
  const nav = navigator as AudioNav;
  if (nav.audioSession) nav.audioSession.type = 'playback';
  return () => {
    if (nav.audioSession) nav.audioSession.type = 'auto';
  };
}

let current: { stop: () => void } | null = null;

/**
 * Plays one prebuilt alert file.
 * The file already contains the chime, repeated, then the speech.
 * onEnded runs when that file finishes. It does not run when stop() cuts it off,
 * and it does not run when the browser refuses play(). A refused play used to
 * skip a separate wav chime and jump to the speech; one file cannot do that.
 * A new play stops the previous one.
 */
export function playAlertFile(
  url: string,
  options?: { onEnded?: () => void },
): { stop: () => void } {
  current?.stop();
  const release = alertSession();
  const audio = new Audio(url);
  let stopped = false;
  let finished = false;

  const finish = () => {
    if (stopped || finished) return;
    finished = true;
    release();
    options?.onEnded?.();
  };

  const stop = () => {
    if (stopped) return;
    stopped = true;
    audio.pause();
    release();
    if (current?.stop === stop) current = null;
  };

  audio.addEventListener('ended', finish);
  audio.addEventListener('error', () => {
    /* A missing file ends this play. It does not burn the rest of the loop. */
  });
  void audio.play().catch(() => {
    /* Autoplay can refuse the file. Leave the loop where it is so a later alert can try. */
  });

  current = { stop };
  return current;
}
