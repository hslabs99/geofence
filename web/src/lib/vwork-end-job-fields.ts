import type { VworkRequiredField } from '@/lib/vwork-api';
import { journeyGapMessage } from '@/lib/journey-capture';

export { journeyGapMessage };

/** Values already stored on the driver job that can fill a VWork text field. */
export type EndJobKnownJob = {
  truck_id: string | null;
  truck_rego: string | null;
  trailer_rego: string | null;
  confirmed_driver: string | null;
  driver: string | null;
};

export type EndJobChoice = { label: string; value: string };

/** One empty required field the driver still has to answer. */
export type EndJobQuestion = {
  name: string;
  type: string;
  options: EndJobChoice[];
  /** False when this phone cannot collect the field, such as a signature. */
  collectable: boolean;
  placeholder?: string;
};

/** Answer written to VWork before the job is completed. `data` is base64 for a photo. */
export type EndJobAnswer = {
  name: string;
  type: string;
  value: string;
  data?: string;
  pickListId?: string | null;
};

const COLLECTABLE = new Set(['text', 'number', 'currency', 'datetime', 'pick_list', 'checkbox', 'image', 'link']);
const MAX_IMAGE_BYTES = 4_500_000;

function fieldKey(name: string): string {
  return name.toLowerCase().replace(/[^a-z0-9]/g, '');
}

function knownText(job: EndJobKnownJob, name: string): string | null {
  const key = fieldKey(name);
  const raw =
    key === 'truckid'
      ? job.truck_id
      : key === 'truckrego'
        ? job.truck_rego
        : key === 'trailerrego'
          ? job.trailer_rego
          : key === 'drivername'
            ? job.confirmed_driver?.trim() || job.driver
            : null;
  const value = raw?.trim() ?? '';
  return value === '' ? null : value;
}

function choices(field: VworkRequiredField): EndJobChoice[] {
  if (field.type === 'checkbox') return [
    { label: 'Yes', value: 'T' },
    { label: 'No', value: 'F' },
  ];
  if (field.type === 'pick_list') {
    const values = field.options.length > 0 ? field.options : ['No', 'Yes'];
    return values.map((value) => ({ label: value, value }));
  }
  return [];
}

function questionsFor(fields: VworkRequiredField[], job: EndJobKnownJob): EndJobQuestion[] {
  const questions: EndJobQuestion[] = [];
  for (const field of fields) {
    if (field.value.trim() !== '') continue;
    if ((field.type || 'text') === 'text' && knownText(job, field.name)) continue;
    const key = fieldKey(field.name);
    questions.push({
      name: field.name,
      type: field.type || 'text',
      options: choices(field),
      collectable: COLLECTABLE.has(field.type || 'text'),
      placeholder: key === 'trailerrego' ? 'NA if there is no trailer' : undefined,
    });
  }
  return questions;
}

function knownAnswers(fields: VworkRequiredField[], job: EndJobKnownJob): EndJobAnswer[] {
  const answers: EndJobAnswer[] = [];
  for (const field of fields) {
    if (field.value.trim() !== '') continue;
    if ((field.type || 'text') !== 'text') continue;
    const value = knownText(job, field.name);
    if (!value) continue;
    answers.push({ name: field.name, type: 'text', value, pickListId: field.pickListId });
  }
  return answers;
}

function imageAnswerError(name: string, data: string): string | null {
  if (!data) return `Take a photo for ${name}.`;
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(data) || data.length > 6_200_000) {
    return `That photo for ${name} could not be read. Take it again.`;
  }
  const bytes = Buffer.from(data, 'base64');
  if (bytes.length < 32 || bytes.length > MAX_IMAGE_BYTES) {
    return `That photo for ${name} is too large. Take it again, closer to the page.`;
  }
  const jpeg = bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff;
  const png = bytes[0] === 0x89 && bytes[1] === 0x50 && bytes[2] === 0x4e && bytes[3] === 0x47;
  const pdf = bytes[0] === 0x25 && bytes[1] === 0x50 && bytes[2] === 0x44 && bytes[3] === 0x46;
  if (!jpeg && !png && !pdf) return `Use a photo for ${name}.`;
  return null;
}

function answerError(question: EndJobQuestion, value: string, data: string): string | null {
  if (!question.collectable) return `${question.name} has to be completed in VWork before the job can end.`;
  if (question.type === 'image') return imageAnswerError(question.name, data);
  if (question.type === 'pick_list' || question.type === 'checkbox') {
    if (!question.options.some((option) => option.value === value)) return `Choose ${question.name}.`;
    return null;
  }
  if (question.type === 'number' || question.type === 'currency') {
    if (!/^\d+(\.\d+)?$/.test(value) || value.length > 20) return `Enter a number for ${question.name}.`;
    return null;
  }
  if (question.type === 'link') {
    if (!/^https?:\/\/\S+$/i.test(value) || value.length > 500) return `Enter a link for ${question.name}.`;
    return null;
  }
  if (question.type === 'datetime') {
    if (value === '' || value.length > 40 || /[<>]/.test(value)) return `Enter ${question.name}.`;
    return null;
  }
  if (value === '' || value.length > 200) return `Enter ${question.name}.`;
  return null;
}

type Submitted = { name: string; value: string; data: string };

function readSubmitted(raw: unknown): Submitted[] | null {
  if (!Array.isArray(raw) || raw.length > 30) return null;
  const out: Submitted[] = [];
  for (const item of raw) {
    if (!item || typeof item !== 'object') return null;
    const record = item as Record<string, unknown>;
    const name = typeof record.name === 'string' ? record.name.trim() : '';
    if (name === '' || name.length > 160) return null;
    const value = typeof record.value === 'string' ? record.value.trim() : '';
    const data = typeof record.data === 'string' ? record.data.replace(/^data:[^,]*,/, '').replace(/\s/g, '') : '';
    out.push({ name, value, data });
  }
  return out;
}

/**
 * Empty required fields the driver must answer before step 5 is stored.
 * Text we already have (truck, rego, driver name) is filled in without asking again.
 * Pass `answering` once the phone has submitted the form.
 */
export function resolveEndJobFields(
  fields: VworkRequiredField[],
  job: EndJobKnownJob,
  submitted: unknown,
  answering: boolean,
): { kind: 'ready'; answers: EndJobAnswer[] } | { kind: 'ask'; questions: EndJobQuestion[] } | { kind: 'invalid'; message: string } {
  const questions = questionsFor(fields, job);
  const known = knownAnswers(fields, job);
  if (!answering || questions.length === 0) {
    return questions.length > 0 ? { kind: 'ask', questions } : { kind: 'ready', answers: known };
  }
  const parsed = readSubmitted(submitted);
  if (!parsed) return { kind: 'invalid', message: 'Those answers could not be read. Try End job again.' };
  const byName = new Map(parsed.map((item) => [item.name, item]));
  const sameQuestions =
    questions.every((question) => byName.has(question.name)) && byName.size === questions.length;
  if (!sameQuestions) return { kind: 'ask', questions };
  const answers = [...known];
  for (const question of questions) {
    const item = byName.get(question.name);
    if (!item) return { kind: 'ask', questions };
    const message = answerError(question, item.value, item.data);
    if (message) return { kind: 'invalid', message };
    const field = fields.find((candidate) => candidate.name === question.name);
    answers.push({
      name: question.name,
      type: question.type,
      value: question.type === 'image' ? '' : item.value,
      data: question.type === 'image' ? item.data : undefined,
      pickListId: field?.pickListId ?? null,
    });
  }
  return { kind: 'ready', answers };
}

export type JourneyValues = {
  truck_id: string | null;
  truck_rego: string | null;
  trailer_rego: string | null;
  confirmed_driver: string | null;
  driver: string | null;
  final_load: string | null;
  contains_mog: string | null;
  weighbridge_weight: string | null;
  field_docket_number: string | null;
};

function yesNo(value: string | null | undefined): 'Yes' | 'No' | null {
  const text = value?.trim().toLowerCase();
  if (text === 'yes') return 'Yes';
  if (text === 'no') return 'No';
  return null;
}

function matchOption(value: string, options: string[]): string {
  const found = options.find((option) => option.trim().toLowerCase() === value.trim().toLowerCase());
  return found ?? value;
}

/** Stored header values for the empty required fields on this VWork job. */
export function journeyAnswersForVwork(
  fields: VworkRequiredField[],
  job: JourneyValues,
  photo: string | null,
): EndJobAnswer[] {
  const answers: EndJobAnswer[] = [];
  for (const field of fields) {
    if (field.value.trim() !== '') continue;
    const key = fieldKey(field.name);
    const photoField = field.type === 'image' || key.includes('photo') || key.includes('image');
    if (photoField && (key.includes('weigh') || key.includes('docket'))) {
      const data = (photo ?? '').replace(/\s/g, '');
      if (!data || imageAnswerError(field.name, data)) continue;
      answers.push({ name: field.name, type: 'image', value: '', data, pickListId: field.pickListId });
      continue;
    }
    let raw: string | null = null;
    if (key === 'truckid') raw = job.truck_id?.trim() || null;
    else if (key === 'truckrego') raw = job.truck_rego?.trim() || null;
    else if (key === 'trailerrego') raw = job.trailer_rego?.trim() || 'NA';
    else if (key === 'drivername') raw = job.confirmed_driver?.trim() || job.driver?.trim() || null;
    else if (key === 'fielddocketnumber' || key === 'fielddocket') raw = job.field_docket_number?.trim() || null;
    else if (key.includes('finalload')) raw = yesNo(job.final_load);
    else if (key.includes('mog')) raw = yesNo(job.contains_mog);
    else if (key.includes('weigh') && (key.includes('weight') || field.type === 'number')) raw = job.weighbridge_weight?.trim() || null;
    if (!raw) continue;
    const value = field.type === 'pick_list' || field.type === 'checkbox' ? matchOption(raw, field.options) : raw;
    answers.push({ name: field.name, type: field.type || 'text', value, pickListId: field.pickListId });
  }
  return answers;
}

/** Rejects a docket photo that VWork would not accept. */
export function savedPhotoError(data: string): string | null {
  return imageAnswerError('Weighbridge docket photo', data);
}

/** Log line for the answers. Photos are named, not included. */
export function endJobAnswerSummary(answers: EndJobAnswer[]): string {
  return answers
    .map((answer) => (answer.type === 'image' ? `${answer.name} photo` : `${answer.name} = ${answer.value}`))
    .join('; ')
    .slice(0, 500);
}
