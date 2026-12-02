/** Compulsory answers the driver enters on the job, after step 0. Which set depends on the VWork account. */

export type JourneyCaptureKey = 'fieldDocket' | 'photo' | 'weight' | 'finalLoad' | 'containsMog';

export type JourneyCaptureJob = {
  field_docket_number: string | null;
  final_load: string | null;
  contains_mog: string | null;
  weighbridge_weight: string | null;
  has_weighbridge_photo: boolean | null;
};

const LABELS: Record<JourneyCaptureKey, string> = {
  fieldDocket: 'the field docket number',
  photo: 'the weighbridge docket photo',
  weight: 'the weighbridge weight',
  finalLoad: 'Final load',
  containsMog: 'Contains MOG',
};

/** Delegat needs the docket and weighbridge. Others needs Final load and Contains MOG. */
export function journeyCaptureKeys(account: string | null | undefined): JourneyCaptureKey[] {
  if (account === 'delegat') return ['fieldDocket', 'photo', 'weight'];
  if (account === 'others') return ['finalLoad', 'containsMog'];
  return [];
}

function yesNo(value: string | null | undefined): boolean {
  const text = value?.trim().toLowerCase();
  return text === 'yes' || text === 'no';
}

export function journeyFieldFilled(key: JourneyCaptureKey, job: JourneyCaptureJob): boolean {
  if (key === 'fieldDocket') return Boolean(job.field_docket_number?.trim());
  if (key === 'photo') return job.has_weighbridge_photo === true;
  if (key === 'weight') return Boolean(job.weighbridge_weight?.trim());
  if (key === 'finalLoad') return yesNo(job.final_load);
  return yesNo(job.contains_mog);
}

export function journeyFieldGaps(
  account: string | null | undefined,
  job: JourneyCaptureJob,
): { key: JourneyCaptureKey; label: string }[] {
  return journeyCaptureKeys(account)
    .filter((key) => !journeyFieldFilled(key, job))
    .map((key) => ({ key, label: LABELS[key] }));
}

/** Sentence for the End job prompt. Null when this account's fields are filled. */
export function journeyGapMessage(account: string | null | undefined, job: JourneyCaptureJob): string | null {
  const gaps = journeyFieldGaps(account, job);
  if (gaps.length === 0) return null;
  const labels = gaps.map((gap) => gap.label);
  const list = labels.length === 1 ? labels[0] : `${labels.slice(0, -1).join(', ')} and ${labels[labels.length - 1]}`;
  const verb = gaps.every((gap) => gap.key === 'finalLoad' || gap.key === 'containsMog') ? 'Choose' : 'Enter';
  return `${verb} ${list} before ending the job.`;
}
