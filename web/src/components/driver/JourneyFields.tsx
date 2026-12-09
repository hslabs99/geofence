'use client';

import { useEffect, useRef, useState } from 'react';
import type { DriverJob } from '@/lib/driver-jobs';
import { journeyCaptureKeys, journeyFieldFilled, type JourneyCaptureKey } from '@/lib/journey-capture';

const MAX_EDGE = 1600;

function compressPhoto(file: File): Promise<string> {
  return new Promise((resolve, reject) => {
    const url = URL.createObjectURL(file);
    const image = new Image();
    image.onload = () => {
      URL.revokeObjectURL(url);
      const scale = Math.min(1, MAX_EDGE / Math.max(image.width, image.height));
      const canvas = document.createElement('canvas');
      canvas.width = Math.max(1, Math.round(image.width * scale));
      canvas.height = Math.max(1, Math.round(image.height * scale));
      const ctx = canvas.getContext('2d');
      if (!ctx) {
        reject(new Error('This phone could not prepare the photo.'));
        return;
      }
      ctx.drawImage(image, 0, 0, canvas.width, canvas.height);
      const preview = canvas.toDataURL('image/jpeg', 0.72);
      const data = preview.split(',')[1] ?? '';
      if (!data) {
        reject(new Error('This phone could not prepare the photo.'));
        return;
      }
      if (data.length > 6_000_000) {
        reject(new Error('That photo is too large. Take it again, closer to the page.'));
        return;
      }
      resolve(data);
    };
    image.onerror = () => {
      URL.revokeObjectURL(url);
      reject(new Error('That photo could not be read. Take it again.'));
    };
    image.src = url;
  });
}

function yesNo(value: string | null | undefined): 'Yes' | 'No' | null {
  const text = value?.trim().toLowerCase();
  if (text === 'yes') return 'Yes';
  if (text === 'no') return 'No';
  return null;
}

const tagBase = 'min-w-0 flex-1 cursor-pointer select-none truncate rounded-full px-2.5 py-1 text-center text-xs font-semibold outline-none disabled:cursor-default';

function pill(filled: boolean): string {
  return `${tagBase} ${filled ? 'bg-[#1f9d55] text-white' : 'bg-[#b42318] text-white'}`;
}

/** Small header buttons for the questions turned on for this job, above step 0. */
export default function JourneyFields({
  jobId,
  job,
  watch,
  staff,
  keys: configuredKeys,
  focus,
  onFocusHandled,
  onSaved,
}: {
  jobId: string;
  job: DriverJob;
  watch: boolean;
  staff: { control?: true; actor?: { email: string; role: 'Super Admin' | 'Admin' } };
  /** Questions enabled in driver app settings. Omitted until that list has loaded. */
  keys?: JourneyCaptureKey[];
  focus?: JourneyCaptureKey | null;
  onFocusHandled?: () => void;
  onSaved: (job: DriverJob) => void;
}) {
  const locked = watch || Boolean(job.step_5_click?.trim());
  const keys = configuredKeys ?? journeyCaptureKeys(job.vwork_account);
  const [yesNoKey, setYesNoKey] = useState<'finalLoad' | 'containsMog' | null>(null);
  const [docketOpen, setDocketOpen] = useState(false);
  const [docket, setDocket] = useState(job.field_docket_number ?? '');
  const [weightOpen, setWeightOpen] = useState(false);
  const [weight, setWeight] = useState(job.weighbridge_weight ?? '');
  const [photoOpen, setPhotoOpen] = useState(false);
  const [preview, setPreview] = useState<string | null>(null);
  const [previewIsLocal, setPreviewIsLocal] = useState(false);
  const [busy, setBusy] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const cameraRef = useRef<HTMLInputElement>(null);
  const filled = (key: JourneyCaptureKey) => journeyFieldFilled(key, job);
  const finalLoad = yesNo(job.final_load);
  const containsMog = yesNo(job.contains_mog);
  const docketText = job.field_docket_number?.trim() ?? '';
  const weightText = job.weighbridge_weight?.trim() ?? '';
  const hasPhoto = job.has_weighbridge_photo === true;

  useEffect(() => {
    setDocket(job.field_docket_number ?? '');
  }, [job.field_docket_number]);

  useEffect(() => {
    setWeight(job.weighbridge_weight ?? '');
  }, [job.weighbridge_weight]);

  useEffect(() => {
    if (!focus) return;
    if (focus === 'fieldDocket') setDocketOpen(true);
    else if (focus === 'weight') setWeightOpen(true);
    else if (focus === 'photo') setPhotoOpen(true);
    else if (focus === 'finalLoad' || focus === 'containsMog') setYesNoKey(focus);
    onFocusHandled?.();
  }, [focus, onFocusHandled]);

  useEffect(() => {
    if (!photoOpen || !hasPhoto || previewIsLocal) return;
    let cancelled = false;
    let objectUrl = '';
    fetch(`/api/driver-jobs/${encodeURIComponent(jobId)}/weighbridge-photo`, { cache: 'no-store' })
      .then(async (response) => (response.ok ? response.blob() : null))
      .then((blob) => {
        if (!blob || cancelled) return;
        objectUrl = URL.createObjectURL(blob);
        setPreview(objectUrl);
      })
      .catch(() => undefined);
    return () => {
      cancelled = true;
      if (objectUrl) URL.revokeObjectURL(objectUrl);
    };
  }, [jobId, hasPhoto, previewIsLocal, photoOpen]);

  async function save(body: Record<string, unknown>, key: string): Promise<boolean> {
    if (locked) return false;
    setError(null);
    setBusy(key);
    try {
      const response = await fetch(`/api/driver-jobs/${encodeURIComponent(jobId)}/journey`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...body, ...staff }),
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data?.error ?? response.statusText);
      onSaved(data.row as DriverJob);
      return true;
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
      return false;
    } finally {
      setBusy(null);
    }
  }

  async function chooseYesNo(value: 'Yes' | 'No') {
    if (!yesNoKey) return;
    const body = yesNoKey === 'finalLoad' ? { finalLoad: value } : { containsMog: value };
    const saved = await save(body, yesNoKey);
    if (saved) setYesNoKey(null);
  }

  async function onPhoto(file: File | undefined) {
    if (!file || locked) return;
    setError(null);
    setBusy('photo');
    try {
      const photo = await compressPhoto(file);
      const saved = await save({ photo }, 'photo');
      if (!saved) return;
      setPreview(`data:image/jpeg;base64,${photo}`);
      setPreviewIsLocal(true);
      setPhotoOpen(true);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
      setBusy(null);
    }
  }

  function openCamera() {
    if (locked) return;
    setError(null);
    cameraRef.current?.click();
  }

  if (keys.length === 0) return null;

  const yesNoTitle = yesNoKey === 'finalLoad' ? 'Final load' : 'Contains MOG';

  return (
    <>
      <div className="flex flex-nowrap items-center gap-1">
        {keys.map((key) => {
          if (key === 'fieldDocket') {
            return (
              <button key={key} type="button" disabled={locked} onClick={() => { setError(null); setDocketOpen(true); }} className={pill(filled(key))}>
                {docketText ? `Docket ${docketText}` : 'Docket'}
              </button>
            );
          }
          if (key === 'photo') {
            return (
              <button key={key} type="button" disabled={locked || busy === 'photo'} onClick={() => { setError(null); hasPhoto ? setPhotoOpen(true) : openCamera(); }} className={pill(filled(key))}>
                {busy === 'photo' ? 'Photo…' : 'Photo'}
              </button>
            );
          }
          if (key === 'weight') {
            return (
              <button key={key} type="button" disabled={locked} onClick={() => { setError(null); setWeightOpen(true); }} className={pill(filled(key))}>
                {weightText ? `Weight ${weightText}` : 'Weight'}
              </button>
            );
          }
          if (key === 'finalLoad') {
            return (
              <button key={key} type="button" disabled={locked} onClick={() => { setError(null); setYesNoKey('finalLoad'); }} className={pill(filled(key))}>
                {finalLoad ? `Final ${finalLoad}` : 'Final'}
              </button>
            );
          }
          return (
            <button key={key} type="button" disabled={locked} onClick={() => { setError(null); setYesNoKey('containsMog'); }} className={pill(filled(key))}>
              {containsMog ? `MOG ${containsMog}` : 'MOG'}
            </button>
          );
        })}
      </div>
      <input
        ref={cameraRef}
        type="file"
        accept="image/*"
        capture="environment"
        className="sr-only"
        disabled={locked || busy != null}
        onChange={(event) => {
          const file = event.target.files?.[0];
          event.target.value = '';
          void onPhoto(file);
        }}
      />
      {yesNoKey && (
        <div className="fixed inset-0 z-[80] flex items-center justify-center bg-black/45 p-4" role="dialog" aria-modal="true">
          <div className="w-full max-w-[22rem] rounded-2xl bg-white p-5 shadow-xl">
            <p className="text-lg font-semibold text-[#1c2430]">{yesNoTitle}</p>
            <div className="mt-4 grid grid-cols-2 gap-3">
              <button type="button" disabled={busy != null} onClick={() => void chooseYesNo('Yes')} className="h-12 rounded-2xl bg-[#1f9d55] text-base font-semibold text-white disabled:opacity-60">
                Yes
              </button>
              <button type="button" disabled={busy != null} onClick={() => void chooseYesNo('No')} className="h-12 rounded-2xl bg-[#b42318] text-base font-semibold text-white disabled:opacity-60">
                No
              </button>
            </div>
            {error ? <p className="mt-3 text-sm text-[#b42318]">{error}</p> : null}
            <button type="button" onClick={() => { setYesNoKey(null); setError(null); }} className="mt-4 h-12 w-full rounded-2xl bg-[#e4e7ec] text-base font-semibold text-[#1c2430]">
              Cancel
            </button>
          </div>
        </div>
      )}
      {docketOpen && (
        <div className="fixed inset-0 z-[80] flex items-end justify-center bg-black/45 sm:items-center" role="dialog" aria-modal="true">
          <div className="w-full max-w-[430px] rounded-t-2xl bg-white p-5 shadow-xl sm:rounded-2xl">
            <p className="text-lg font-semibold text-[#1c2430]">Field docket number</p>
            <input
              value={docket}
              onChange={(event) => setDocket(event.target.value)}
              disabled={locked || busy != null}
              autoFocus
              maxLength={40}
              placeholder="Docket number"
              className="mt-3 h-12 w-full rounded-xl border border-[#d0d5dd] px-3 text-base text-[#1c2430] placeholder:text-[#98a2b3] disabled:bg-[#f2f4f7]"
            />
            {error ? <p className="mt-3 text-sm text-[#b42318]">{error}</p> : null}
            <button
              type="button"
              disabled={locked || busy != null}
              onClick={() => {
                void (async () => {
                  if (docket.trim() === (job.field_docket_number ?? '')) {
                    setDocketOpen(false);
                    return;
                  }
                  const saved = await save({ fieldDocket: docket }, 'docket');
                  if (saved) setDocketOpen(false);
                })();
              }}
              className="mt-4 h-12 w-full rounded-2xl bg-[#1f9d55] text-base font-semibold text-white disabled:opacity-60"
            >
              {busy === 'docket' ? 'Saving…' : 'Save'}
            </button>
            <button type="button" onClick={() => { setDocketOpen(false); setDocket(job.field_docket_number ?? ''); setError(null); }} className="mt-2 h-12 w-full rounded-2xl bg-[#e4e7ec] text-base font-semibold text-[#1c2430]">
              Cancel
            </button>
          </div>
        </div>
      )}
      {weightOpen && (
        <div className="fixed inset-0 z-[80] flex items-end justify-center bg-black/45 sm:items-center" role="dialog" aria-modal="true">
          <div className="w-full max-w-[430px] rounded-t-2xl bg-white p-5 shadow-xl sm:rounded-2xl">
            <p className="text-lg font-semibold text-[#1c2430]">Weighbridge weight</p>
            <input
              value={weight}
              onChange={(event) => setWeight(event.target.value)}
              disabled={locked || busy != null}
              autoFocus
              inputMode="decimal"
              placeholder="Weight"
              className="mt-3 h-12 w-full rounded-xl border border-[#d0d5dd] px-3 text-base text-[#1c2430] placeholder:text-[#98a2b3] disabled:bg-[#f2f4f7]"
            />
            {error ? <p className="mt-3 text-sm text-[#b42318]">{error}</p> : null}
            <button
              type="button"
              disabled={locked || busy != null}
              onClick={() => {
                void (async () => {
                  if (weight.trim() === (job.weighbridge_weight ?? '')) {
                    setWeightOpen(false);
                    return;
                  }
                  const saved = await save({ weighbridgeWeight: weight }, 'weight');
                  if (saved) setWeightOpen(false);
                })();
              }}
              className="mt-4 h-12 w-full rounded-2xl bg-[#1f9d55] text-base font-semibold text-white disabled:opacity-60"
            >
              {busy === 'weight' ? 'Saving…' : 'Save'}
            </button>
            <button type="button" onClick={() => { setWeightOpen(false); setWeight(job.weighbridge_weight ?? ''); setError(null); }} className="mt-2 h-12 w-full rounded-2xl bg-[#e4e7ec] text-base font-semibold text-[#1c2430]">
              Cancel
            </button>
          </div>
        </div>
      )}
      {photoOpen && (
        <div className="fixed inset-0 z-[80] flex items-end justify-center bg-black/45 sm:items-center" role="dialog" aria-modal="true">
          <div className="w-full max-w-[430px] rounded-t-2xl bg-white p-5 shadow-xl sm:rounded-2xl">
            <p className="text-lg font-semibold text-[#1c2430]">Weighbridge docket photo</p>
            {hasPhoto ? <p className="mt-1 text-sm font-semibold text-[#1f9d55]">Photo saved</p> : <p className="mt-1 text-sm text-[#667085]">Take a photo of the docket with the phone camera.</p>}
            {preview ? (
              // eslint-disable-next-line @next/next/no-img-element
              <img src={preview} alt="Weighbridge docket" className="mt-3 max-h-64 w-full rounded-xl bg-[#f4f7f8] object-contain" />
            ) : null}
            {error ? <p className="mt-3 text-sm text-[#b42318]">{error}</p> : null}
            <button type="button" disabled={locked || busy != null} onClick={openCamera} className="mt-4 h-12 w-full rounded-2xl bg-[#1f9d55] text-base font-semibold text-white disabled:opacity-60">
              {busy === 'photo' ? 'Preparing photo…' : hasPhoto ? 'Retake photo' : 'Take photo'}
            </button>
            <button type="button" onClick={() => { setPhotoOpen(false); setError(null); }} className="mt-2 h-12 w-full rounded-2xl bg-[#e4e7ec] text-base font-semibold text-[#1c2430]">
              Close
            </button>
          </div>
        </div>
      )}
    </>
  );
}
