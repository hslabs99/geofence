'use client';

import { useEffect, useState } from 'react';

export type InstallPromptEvent = Event & {
  prompt: () => Promise<void>;
  userChoice: Promise<{ outcome: 'accepted' | 'dismissed' }>;
};

let promptEvent: InstallPromptEvent | null = null;
let bound = false;
const listeners = new Set<() => void>();

function notify() {
  listeners.forEach((listener) => listener());
}

function bindInstallPrompt() {
  if (bound || typeof window === 'undefined') return;
  bound = true;
  window.addEventListener('beforeinstallprompt', (event) => {
    event.preventDefault();
    promptEvent = event as InstallPromptEvent;
    notify();
  });
}

bindInstallPrompt();

/** True when this browser can add the page in one tap. */
export function useCanInstall(): boolean {
  const [ready, setReady] = useState(promptEvent != null);
  useEffect(() => {
    const update = () => setReady(promptEvent != null);
    listeners.add(update);
    update();
    return () => {
      listeners.delete(update);
    };
  }, []);
  return ready;
}

/** Opens the browser install dialog. The prompt can only be used once. */
export async function runInstallPrompt(): Promise<'accepted' | 'dismissed' | 'unavailable'> {
  const event = promptEvent;
  if (!event) return 'unavailable';
  promptEvent = null;
  notify();
  await event.prompt();
  const choice = await event.userChoice;
  return choice.outcome;
}

/** Registers the driver service worker so the phone can offer a home-screen icon. */
export function DriverPwa() {
  useEffect(() => {
    if (!('serviceWorker' in navigator)) return;
    navigator.serviceWorker.register('/driver-sw.js').catch(() => {});
  }, []);
  return null;
}
