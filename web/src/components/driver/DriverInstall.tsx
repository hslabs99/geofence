'use client';

import { useEffect, useState } from 'react';
import Link from 'next/link';
import { runInstallPrompt, useCanInstall } from '@/components/driver/DriverPwa';

type PhoneKind = 'installed' | 'ios-safari' | 'ios-other' | 'android-chrome' | 'android-other' | 'desktop';

function phoneBrowser(): PhoneKind {
  const nav = window.navigator;
  const ua = nav.userAgent || '';
  const standalone =
    window.matchMedia('(display-mode: standalone)').matches ||
    (nav as Navigator & { standalone?: boolean }).standalone === true;
  if (standalone) return 'installed';
  const iOS = /iPad|iPhone|iPod/.test(ua) || (nav.platform === 'MacIntel' && nav.maxTouchPoints > 1);
  if (iOS) {
    const other = /CriOS|FxiOS|EdgiOS|OPiOS|DuckDuckGo|GSA\/|FBAN|FBAV|Instagram|Line\/|Twitter|Snapchat|WhatsApp|Gmail|LinkedIn|MicroMessenger/i.test(ua);
    return /Safari/i.test(ua) && !other ? 'ios-safari' : 'ios-other';
  }
  if (/Android/i.test(ua)) {
    const inApp = /; wv\)|FBAN|FBAV|Instagram|Line\/|Twitter|Snapchat|WhatsApp/i.test(ua);
    const chrome = /Chrome\/\d/.test(ua) && !/EdgA|OPR|UCBrowser|YaBrowser/i.test(ua) && !inApp;
    return chrome ? 'android-chrome' : 'android-other';
  }
  return 'desktop';
}

function ShareIcon() {
  return (
    <svg viewBox="0 0 24 24" className="inline-block h-6 w-6 align-[-4px]" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M12 3v12" />
      <path d="M7 8l5-5 5 5" />
      <path d="M5 13v6a2 2 0 002 2h10a2 2 0 002-2v-6" />
    </svg>
  );
}

function Step({ n, children }: { n: number; children: React.ReactNode }) {
  return (
    <li className="flex gap-3">
      <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-full bg-[#1f9d55] text-base font-semibold text-white">{n}</span>
      <p className="pt-1 text-lg leading-snug text-[#1c2430]">{children}</p>
    </li>
  );
}

function IphoneSteps() {
  return (
    <ol className="flex flex-col gap-4">
      <Step n={1}>
        Tap the Share button <ShareIcon /> at the bottom of Safari.
      </Step>
      <Step n={2}>Scroll down and tap Add to Home Screen.</Step>
      <Step n={3}>Tap Add at the top right.</Step>
    </ol>
  );
}

function AndroidSteps() {
  return (
    <ol className="flex flex-col gap-4">
      <Step n={1}>Tap the menu at the top right. It is three dots or three lines.</Step>
      <Step n={2}>Tap Add to Home screen, or Install app.</Step>
      <Step n={3}>Tap Add or Install.</Step>
    </ol>
  );
}

/** The page a driver opens from the emailed link. One path puts Driver on the home screen. */
export function DriverInstall() {
  const canInstall = useCanInstall();
  const [kind, setKind] = useState<PhoneKind | null>(null);
  const [added, setAdded] = useState(false);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    setKind(phoneBrowser());
  }, []);

  async function add() {
    setBusy(true);
    try {
      const outcome = await runInstallPrompt();
      if (outcome === 'accepted') setAdded(true);
    } finally {
      setBusy(false);
    }
  }

  function openInChrome() {
    const stripped = window.location.href.replace(/^https?:\/\//, '');
    window.location.href = `intent://${stripped}#Intent;scheme=https;package=com.android.chrome;end`;
  }

  const done = added || kind === 'installed';

  return (
    <div className="flex flex-1 flex-col px-5 pb-[max(1.5rem,env(safe-area-inset-bottom))] pt-[max(1.5rem,env(safe-area-inset-top))]">
      <p className="text-sm font-semibold uppercase tracking-[0.18em] text-[#1f9d55]">Driver</p>
      <h1 className="mt-2 text-3xl font-semibold tracking-tight text-[#1c2430]">
        {done ? 'Driver is on this phone' : 'Add Driver to this phone'}
      </h1>
      <p className="mt-2 text-base leading-snug text-[#667085]">
        {done
          ? 'Open it from the home screen, then sign in with your truck ID.'
          : 'This puts a Driver button on your home screen. It works like an app.'}
      </p>

      {done ? (
        <Link
          href="/driver"
          className="mt-8 flex h-14 items-center justify-center rounded-2xl bg-[#1f9d55] text-lg font-semibold text-white"
        >
          Sign in
        </Link>
      ) : (
        <div className="mt-8 flex flex-col gap-6">
          {canInstall && (
            <button
              type="button"
              onClick={() => void add()}
              disabled={busy}
              className="h-14 w-full rounded-2xl bg-[#1f9d55] text-lg font-semibold text-white disabled:opacity-60"
            >
              {busy ? 'Opening…' : 'Add to home screen'}
            </button>
          )}

          {kind === 'ios-other' && (
            <p className="rounded-2xl bg-white px-4 py-3 text-lg leading-snug text-[#1c2430]">
              This page is inside another app. Tap Open in Safari, or the compass icon, then follow the steps.
            </p>
          )}
          {kind === 'android-other' && (
            <button
              type="button"
              onClick={openInChrome}
              className="h-14 w-full rounded-2xl bg-[#1f9d55] text-lg font-semibold text-white"
            >
              Open in Chrome
            </button>
          )}

          {kind === 'ios-safari' || kind === 'ios-other' ? <IphoneSteps /> : null}
          {kind === 'android-chrome' || kind === 'android-other' ? <AndroidSteps /> : null}
          {kind === 'desktop' && (
            <div className="flex flex-col gap-6">
              <p className="text-lg leading-snug text-[#1c2430]">Open this same link on the driver&apos;s iPhone or Android.</p>
              <div>
                <p className="mb-2 text-sm font-semibold uppercase tracking-wide text-[#667085]">iPhone</p>
                <IphoneSteps />
              </div>
              <div>
                <p className="mb-2 text-sm font-semibold uppercase tracking-wide text-[#667085]">Android</p>
                <AndroidSteps />
              </div>
            </div>
          )}
          {kind == null && <p className="text-base text-[#667085]">Checking this phone…</p>}
        </div>
      )}

      {!done && (
        <p className="mt-auto pt-8 text-center text-sm text-[#667085]">
          <Link href="/driver" className="underline">
            Already added it? Sign in
          </Link>
        </p>
      )}
    </div>
  );
}
