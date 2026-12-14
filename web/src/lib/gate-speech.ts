import fs from 'node:fs/promises';
import path from 'node:path';
import { execute, query } from '@/lib/db';
import { GATE_SPEECH_CHIME_NONE, isGateSpeechChime, type GateSpeechChime } from '@/lib/gate-speech-chimes';
import { buildAlertMp3 } from '@/lib/gate-speech-mix';
import {
  GATE_SPEECH_ACCENT,
  GATE_SPEECH_CHIME_COUNT_DEFAULT,
  GATE_SPEECH_CHIME_COUNT_MAX,
  GATE_SPEECH_CHIME_COUNT_MIN,
  GATE_SPEECH_GENDER,
  GATE_SPEECH_PROMPT,
  GATE_SPEECH_PROMPT_MAX,
  GATE_SPEECH_GAP_DEFAULT,
  GATE_SPEECH_GAP_MAX,
  GATE_SPEECH_GAP_MIN,
  GATE_SPEECH_PLAY_MAX,
  GATE_SPEECH_PLAY_MIN,
  GATE_SPEECH_SCENARIOS,
  GATE_SPEECH_VOICE,
  GATE_SPEECH_VOICES,
  GATE_SPEECH_SOUND_DEFAULT,
  defaultPlayCount,
  gateSpeechInstructions,
  isGateSpeechKey,
  isGateSpeechSound,
  parseChimeCount,
  parseGapSeconds,
  parsePlayCount,
  isGateSpeechAccent,
  isGateSpeechGender,
  isGateSpeechVoice,
  voicesForGender,
  type GateSpeechAccent,
  type GateSpeechGender,
  type GateSpeechKey,
  type GateSpeechScenario,
  type GateSpeechSound,
  type GateSpeechVoice,
} from '@/lib/gate-speech-scenarios';

const SPEECH_MODEL = 'gpt-4o-mini-tts';
const SPEECH_MAX = 400;

export type GateSpeechRecord = {
  key: GateSpeechKey;
  alert: GateSpeechScenario['alert'];
  step: GateSpeechScenario['step'];
  label: string;
  place: string;
  note: string | null;
  speechText: string;
  spokenText: string | null;
  spokenPrompt: string | null;
  spokenVoice: string | null;
  chime: GateSpeechChime | typeof GATE_SPEECH_CHIME_NONE;
  /** How many times that chime sits in the one alert file, before the speech. */
  chimeCount: number;
  /** How many times the phone plays that file. */
  playCount: number;
  gapSeconds: number;
  sound: GateSpeechSound;
  /** Speech has been generated. The phone plays the alert file, which may be chimes plus this speech. */
  hasAudio: boolean;
  bytes: number;
  /** The one file the phone plays: chimes, then speech. */
  hasAlert: boolean;
  alertBytes: number;
  generatedAt: string | null;
};

type SpeechRow = {
  scenario: string;
  speech_text: string | null;
  spoken_text: string | null;
  spoken_prompt: string | null;
  spoken_voice: string | null;
  chime: string | null;
  chime_count: number | null;
  play_count: number | null;
  gap_seconds: number | null;
  sound: string | null;
  has_audio: boolean;
  bytes: number | null;
  has_alert: boolean;
  alert_bytes: number | null;
  generated_at: string | null;
};

let ensured: Promise<void> | null = null;

/** The one mp3 the phone plays: chime, repeated, then the voice. Not the voice on its own. */
function speechFilePath(key: GateSpeechKey): string {
  return path.join(process.cwd(), 'public', 'gate-speech', `${key}.mp3`);
}

function chimeWavPath(id: string): string {
  return path.join(process.cwd(), 'public', 'gate-speech', 'chimes', `${id}.wav`);
}

function scenarioNote(row: GateSpeechScenario): string | null {
  return 'note' in row ? row.note : null;
}

function cleanSpeech(text: string): string {
  const speech = text.replace(/\s+/g, ' ').trim();
  if (!speech) throw new Error('Enter the words to speak.');
  if (speech.length > SPEECH_MAX) throw new Error(`Keep the speech under ${SPEECH_MAX} characters.`);
  return speech;
}

function cleanPrompt(text: string): string {
  const prompt = text.replace(/\s+/g, ' ').trim();
  if (!prompt) throw new Error('Enter the tone prompt.');
  if (prompt.length > GATE_SPEECH_PROMPT_MAX) {
    throw new Error(`Keep the tone prompt under ${GATE_SPEECH_PROMPT_MAX} characters.`);
  }
  return prompt;
}

function asAudio(value: unknown): Buffer | null {
  if (value == null) return null;
  if (Buffer.isBuffer(value)) return value.length > 0 ? value : null;
  if (value instanceof Uint8Array) {
    const bytes = Buffer.from(value);
    return bytes.length > 0 ? bytes : null;
  }
  if (typeof value === 'string' && value.length > 0) {
    const hex = value.startsWith('\\x') ? value.slice(2) : value;
    const bytes = Buffer.from(hex, 'hex');
    return bytes.length > 0 ? bytes : null;
  }
  return null;
}

async function fileBytes(key: GateSpeechKey): Promise<number> {
  try {
    const stat = await fs.stat(speechFilePath(key));
    return stat.size;
  } catch {
    return 0;
  }
}

async function readAlertFile(key: GateSpeechKey): Promise<Buffer | null> {
  try {
    const bytes = await fs.readFile(speechFilePath(key));
    return bytes.length > 0 ? bytes : null;
  } catch {
    return null;
  }
}

async function removeAlertFile(key: GateSpeechKey): Promise<void> {
  await fs.unlink(speechFilePath(key)).catch((err: NodeJS.ErrnoException) => {
    if (err.code !== 'ENOENT') throw err;
  });
}

/** Writes the merged gate sound. This is the file the phone plays. */
async function writeAlertFile(key: GateSpeechKey, bytes: Buffer): Promise<void> {
  const file = speechFilePath(key);
  await fs.mkdir(path.dirname(file), { recursive: true });
  await fs.writeFile(file, bytes);
}

export async function ensureGateSpeechSchema(): Promise<void> {
  if (!ensured) {
    ensured = seedGateSpeech().catch((err) => {
      ensured = null;
      throw err;
    });
  }
  return ensured;
}

async function seedGateSpeech(): Promise<void> {
  await execute(`
    CREATE TABLE IF NOT EXISTS tbl_gate_speech (
      scenario     text PRIMARY KEY,
      speech_text  text NOT NULL,
      spoken_text  text,
      audio        bytea,
      generated_at timestamp without time zone
    )`);

  await execute(`ALTER TABLE tbl_gate_speech ADD COLUMN IF NOT EXISTS spoken_prompt text`);
  await execute(`ALTER TABLE tbl_gate_speech ADD COLUMN IF NOT EXISTS spoken_voice text`);
  await execute(`ALTER TABLE tbl_gate_speech ADD COLUMN IF NOT EXISTS chime text`);
  await execute(
    `UPDATE tbl_gate_speech SET chime = $1 WHERE chime IS NULL OR btrim(chime) = ''`,
    [GATE_SPEECH_CHIME_NONE],
  );
  await execute(`ALTER TABLE tbl_gate_speech ADD COLUMN IF NOT EXISTS play_count integer`);
  await execute(`ALTER TABLE tbl_gate_speech ADD COLUMN IF NOT EXISTS gap_seconds integer`);
  await execute(`UPDATE tbl_gate_speech SET play_count = 1 WHERE play_count IS NULL AND scenario LIKE 'amber-%'`);
  await execute(`UPDATE tbl_gate_speech SET play_count = 3 WHERE play_count IS NULL AND scenario LIKE 'red-%'`);
  await execute(`UPDATE tbl_gate_speech SET gap_seconds = $1 WHERE gap_seconds IS NULL`, [GATE_SPEECH_GAP_DEFAULT]);
  await execute(`ALTER TABLE tbl_gate_speech ADD COLUMN IF NOT EXISTS sound text`);
  await execute(
    `UPDATE tbl_gate_speech SET sound = $1 WHERE sound IS NULL OR btrim(sound) = ''`,
    [GATE_SPEECH_SOUND_DEFAULT],
  );
  await execute(`ALTER TABLE tbl_gate_speech ADD COLUMN IF NOT EXISTS chime_count integer`);
  await execute(
    `UPDATE tbl_gate_speech SET chime_count = $1 WHERE chime_count IS NULL`,
    [GATE_SPEECH_CHIME_COUNT_DEFAULT],
  );
  await execute(`ALTER TABLE tbl_gate_speech ADD COLUMN IF NOT EXISTS alert_audio bytea`);

  await execute(`
    CREATE TABLE IF NOT EXISTS tbl_gate_speech_prompt (
      id     smallint PRIMARY KEY,
      prompt text NOT NULL
    )`);
  await execute(`ALTER TABLE tbl_gate_speech_prompt ADD COLUMN IF NOT EXISTS voice text`);
  await execute(`ALTER TABLE tbl_gate_speech_prompt ADD COLUMN IF NOT EXISTS gender text`);
  await execute(`ALTER TABLE tbl_gate_speech_prompt ADD COLUMN IF NOT EXISTS accent text`);
  await execute(`ALTER TABLE tbl_gate_speech_prompt ADD COLUMN IF NOT EXISTS chime text`);
  await execute(
    `UPDATE tbl_gate_speech_prompt SET chime = $1 WHERE chime IS NULL OR btrim(chime) = ''`,
    [GATE_SPEECH_CHIME_NONE],
  );
  await execute(
    `UPDATE tbl_gate_speech_prompt SET voice = $1 WHERE voice IS NULL OR btrim(voice) = ''`,
    [GATE_SPEECH_VOICE],
  );
  await execute(
    `UPDATE tbl_gate_speech_prompt SET gender = $1 WHERE gender IS NULL OR btrim(gender) = ''`,
    [GATE_SPEECH_GENDER],
  );
  await execute(
    `UPDATE tbl_gate_speech_prompt SET accent = $1 WHERE accent IS NULL OR btrim(accent) = ''`,
    [GATE_SPEECH_ACCENT],
  );

  await execute(
    `INSERT INTO tbl_gate_speech_prompt (id, prompt, voice, gender, accent, chime)
     VALUES (1, $1, $2, $3, $4, $5)
     ON CONFLICT (id) DO NOTHING`,
    [GATE_SPEECH_PROMPT, GATE_SPEECH_VOICE, GATE_SPEECH_GENDER, GATE_SPEECH_ACCENT, GATE_SPEECH_CHIME_NONE],
  );

  for (const row of GATE_SPEECH_SCENARIOS) {
    const inserted = await execute(
      `INSERT INTO tbl_gate_speech (scenario, speech_text)
       VALUES ($1, $2)
       ON CONFLICT (scenario) DO NOTHING`,
      [row.key, row.speech],
    );
    const settingSource = row.key === 'red-5' ? 'red-3' : row.key === 'red-fail-start' ? 'red-5' : row.key === 'leaving-vineyard' ? 'amber-2' : null;
    if (inserted > 0 && settingSource) {
      const source = settingSource;
      await execute(
        `UPDATE tbl_gate_speech AS dest
         SET chime = src.chime,
             chime_count = src.chime_count,
             sound = src.sound,
             play_count = src.play_count,
             gap_seconds = src.gap_seconds
         FROM tbl_gate_speech AS src
         WHERE dest.scenario = $1
           AND src.scenario = $2`,
        [row.key, source],
      );
    }
  }
  try {
    await ensureSpokenClip('red-fail-start');
  } catch {
    /* The row is already saved. A later generate still builds the chime and the text. */
  }
}

/** Records one new gate line once, using the same voice as the other gates. A chime still plays if the voice call does not. */
async function ensureSpokenClip(key: GateSpeechKey): Promise<void> {
  const rows = await query<{ bytes: number | null; speech_text: string | null; sound: string | null }>(
    `SELECT COALESCE(octet_length(audio), 0)::int AS bytes, speech_text, sound
     FROM tbl_gate_speech WHERE scenario = $1`,
    [key],
  );
  const row = rows[0];
  if (!row || Number(row.bytes) > 0) return;
  const sound = storedSound(row.sound);
  if (sound === 'off' || sound === 'chime') {
    await ensureAlertAudio(key);
    return;
  }
  const speech = row.speech_text?.trim() || '';
  if (!speech) return;
  const settings = await query<{ prompt: string | null; voice: string | null; gender: string | null; accent: string | null }>(
    `SELECT prompt, voice, gender, accent FROM tbl_gate_speech_prompt WHERE id = 1`,
  );
  const gender = isGateSpeechGender(settings[0]?.gender?.trim() ?? '')
    ? (settings[0]?.gender?.trim() as GateSpeechGender)
    : GATE_SPEECH_GENDER;
  const accent = isGateSpeechAccent(settings[0]?.accent?.trim() ?? '')
    ? (settings[0]?.accent?.trim() as GateSpeechAccent)
    : GATE_SPEECH_ACCENT;
  const prompt = settings[0]?.prompt?.trim() || GATE_SPEECH_PROMPT;
  const voice = voiceFor(settings[0]?.voice, gender);
  const audio = await speak(speech, gateSpeechInstructions(prompt, accent), voice);
  await execute(
    `UPDATE tbl_gate_speech
     SET spoken_text = $2, spoken_prompt = $3, spoken_voice = $4, audio = $5, generated_at = (clock_timestamp() AT TIME ZONE 'UTC')
     WHERE scenario = $1 AND audio IS NULL`,
    [key, speech, gateSpeechInstructions(prompt, accent), voice, audio],
  );
  await ensureAlertAudio(key);
}

export type GateSpeechSettings = {
  prompt: string;
  voice: GateSpeechVoice;
  gender: GateSpeechGender;
  accent: GateSpeechAccent;
  instructions: string;
};

function voiceFor(value: string | null | undefined, gender: GateSpeechGender): GateSpeechVoice {
  const voice = value?.trim() ?? '';
  const match = GATE_SPEECH_VOICES.find((item) => item.id === voice && item.gender === gender);
  if (match) return match.id;
  const fallback = voicesForGender(gender)[0];
  return fallback?.id ?? GATE_SPEECH_VOICE;
}

export async function getGateSpeechSettings(): Promise<GateSpeechSettings> {
  await ensureGateSpeechSchema();
  const rows = await query<{ prompt: string | null; voice: string | null; gender: string | null; accent: string | null }>(
    `SELECT prompt, voice, gender, accent FROM tbl_gate_speech_prompt WHERE id = 1`,
  );
  const gender = isGateSpeechGender(rows[0]?.gender?.trim() ?? '') ? (rows[0]?.gender?.trim() as GateSpeechGender) : GATE_SPEECH_GENDER;
  const accent = isGateSpeechAccent(rows[0]?.accent?.trim() ?? '') ? (rows[0]?.accent?.trim() as GateSpeechAccent) : GATE_SPEECH_ACCENT;
  const prompt = rows[0]?.prompt?.trim() || GATE_SPEECH_PROMPT;
  const voice = voiceFor(rows[0]?.voice, gender);
  return { prompt, voice, gender, accent, instructions: gateSpeechInstructions(prompt, accent) };
}

export async function saveGateSpeechSettings(
  text: string,
  voice: string,
  gender: string,
  accent: string,
): Promise<GateSpeechSettings> {
  await ensureGateSpeechSchema();
  const prompt = cleanPrompt(text);
  const speaker = voice.trim();
  const chosenGender = gender.trim();
  const chosenAccent = accent.trim();
  if (!isGateSpeechGender(chosenGender)) throw new Error('Choose male or female.');
  if (!isGateSpeechAccent(chosenAccent)) throw new Error('Choose an accent country.');
  if (!isGateSpeechVoice(speaker) || !voicesForGender(chosenGender).some((item) => item.id === speaker)) {
    throw new Error('Choose a speaker that matches the gender.');
  }
  const updated = await execute(
    `UPDATE tbl_gate_speech_prompt SET prompt = $1, voice = $2, gender = $3, accent = $4 WHERE id = 1`,
    [prompt, speaker, chosenGender, chosenAccent],
  );
  if (updated === 0) {
    await execute(
      `INSERT INTO tbl_gate_speech_prompt (id, prompt, voice, gender, accent, chime) VALUES (1, $1, $2, $3, $4, $5)`,
      [prompt, speaker, chosenGender, chosenAccent, GATE_SPEECH_CHIME_NONE],
    );
  }
  return {
    prompt,
    voice: speaker,
    gender: chosenGender,
    accent: chosenAccent,
    instructions: gateSpeechInstructions(prompt, chosenAccent),
  };
}

export async function listGateSpeech(): Promise<GateSpeechRecord[]> {
  await ensureGateSpeechSchema();
  await publishStoredAlerts();
  const rows = await query<SpeechRow>(
    `SELECT scenario,
            speech_text,
            spoken_text,
            spoken_prompt,
            spoken_voice,
            chime,
            chime_count,
            play_count,
            gap_seconds,
            sound,
            (audio IS NOT NULL) AS has_audio,
            COALESCE(octet_length(audio), 0)::int AS bytes,
            (alert_audio IS NOT NULL) AS has_alert,
            COALESCE(octet_length(alert_audio), 0)::int AS alert_bytes,
            to_char(generated_at, 'YYYY-MM-DD HH24:MI:SS') AS generated_at
     FROM tbl_gate_speech`,
  );
  const byKey = new Map(rows.map((row) => [row.scenario, row]));
  return Promise.all(GATE_SPEECH_SCENARIOS.map(async (scenario) => {
    const row = byKey.get(scenario.key);
    const onDisk = await fileBytes(scenario.key);
    const inDb = row?.has_audio === true && Number(row.bytes) > 0;
    const alertInDb = row?.has_alert === true && Number(row.alert_bytes) > 0;
    return {
      key: scenario.key,
      alert: scenario.alert,
      step: scenario.step,
      label: scenario.label,
      place: scenario.place,
      note: scenarioNote(scenario),
      speechText: row?.speech_text?.trim() || scenario.speech,
      spokenText: row?.spoken_text?.trim() || null,
      spokenPrompt: row?.spoken_prompt?.trim() || null,
      spokenVoice: row?.spoken_voice?.trim() || null,
      chime: isGateSpeechChime(row?.chime?.trim() ?? '') ? (row?.chime?.trim() as GateSpeechChime | typeof GATE_SPEECH_CHIME_NONE) : GATE_SPEECH_CHIME_NONE,
      chimeCount: storedChimeCount(row?.chime_count),
      playCount: storedPlayCount(row?.play_count, scenario.alert),
      gapSeconds: storedGapSeconds(row?.gap_seconds),
      sound: storedSound(row?.sound),
      hasAudio: inDb,
      bytes: Number(row?.bytes ?? 0),
      hasAlert: alertInDb || onDisk > 0,
      alertBytes: alertInDb ? Number(row?.alert_bytes ?? 0) : onDisk,
      generatedAt: row?.generated_at ?? null,
    };
  }));
}

function storedChimeCount(value: number | null | undefined): number {
  if (value == null) return GATE_SPEECH_CHIME_COUNT_DEFAULT;
  const count = Number(value);
  if (!Number.isInteger(count)) return GATE_SPEECH_CHIME_COUNT_DEFAULT;
  return Math.min(GATE_SPEECH_CHIME_COUNT_MAX, Math.max(GATE_SPEECH_CHIME_COUNT_MIN, count));
}

function storedPlayCount(value: number | null | undefined, alert: 'amber' | 'red'): number {
  if (value == null) return defaultPlayCount(alert);
  const count = Number(value);
  if (!Number.isInteger(count)) return defaultPlayCount(alert);
  return Math.min(GATE_SPEECH_PLAY_MAX, Math.max(GATE_SPEECH_PLAY_MIN, count));
}

function storedGapSeconds(value: number | null | undefined): number {
  if (value == null) return GATE_SPEECH_GAP_DEFAULT;
  const seconds = Number(value);
  if (!Number.isInteger(seconds)) return GATE_SPEECH_GAP_DEFAULT;
  return Math.min(GATE_SPEECH_GAP_MAX, Math.max(GATE_SPEECH_GAP_MIN, seconds));
}

function storedSound(value: string | null | undefined): GateSpeechSound {
  const sound = value?.trim() ?? '';
  return isGateSpeechSound(sound) ? sound : GATE_SPEECH_SOUND_DEFAULT;
}

function storedChime(value: string): GateSpeechChime | typeof GATE_SPEECH_CHIME_NONE {
  const chosen = value.trim();
  if (!isGateSpeechChime(chosen)) throw new Error('Choose a chime.');
  return chosen;
}

/**
 * Whether the open job screen should play this alert, and how to loop the one file.
 * The file itself is built in the backend. The phone does not start a separate chime.
 */
export async function getGateSpeechPlayback(key: GateSpeechKey): Promise<{
  play: boolean;
  playCount: number;
  gapSeconds: number;
}> {
  await ensureGateSpeechSchema();
  if (key === 'leaving-vineyard') {
    try {
      await ensureSpokenClip(key);
    } catch {
      /* The arrival clips do not wait on this. The next leaving alert can record the line. */
    }
  }
  const rows = await query<{
    chime: string | null;
    bytes: number | null;
    alert_bytes: number | null;
    play_count: number | null;
    gap_seconds: number | null;
    sound: string | null;
  }>(
    `SELECT chime, play_count, gap_seconds, sound,
            COALESCE(octet_length(audio), 0)::int AS bytes,
            COALESCE(octet_length(alert_audio), 0)::int AS alert_bytes
     FROM tbl_gate_speech WHERE scenario = $1`,
    [key],
  );
  const stored = rows[0]?.chime?.trim() ?? '';
  const chime = isGateSpeechChime(stored) ? stored : GATE_SPEECH_CHIME_NONE;
  const sound = storedSound(rows[0]?.sound);
  const hasSpeech = Number(rows[0]?.bytes ?? 0) > 0;
  const hasChime = chime !== GATE_SPEECH_CHIME_NONE;
  const hasAlert = Number(rows[0]?.alert_bytes ?? 0) > 0 || (await fileBytes(key)) > 0;
  const wantsSpeech = sound === 'speech' || sound === 'both';
  const wantsChime = sound === 'chime' || sound === 'both';
  const alert = key.startsWith('red') ? 'red' : 'amber';
  const play = sound !== 'off' && (hasAlert || (wantsSpeech && hasSpeech) || (wantsChime && hasChime));
  return {
    play,
    playCount: storedPlayCount(rows[0]?.play_count, alert),
    gapSeconds: storedGapSeconds(rows[0]?.gap_seconds),
  };
}

export async function saveGateSpeechSound(key: GateSpeechKey, sound: string): Promise<GateSpeechRecord> {
  await ensureGateSpeechSchema();
  const chosen = sound.trim();
  if (!isGateSpeechSound(chosen)) throw new Error('Choose chime, text, chime and text, or nothing.');
  const updated = await execute(
    `UPDATE tbl_gate_speech SET sound = $2 WHERE scenario = $1`,
    [key, chosen],
  );
  if (updated === 0) throw new Error('That alert was not found.');
  await rebuildAlertAudio(key);
  return savedClip(key);
}

export async function saveGateSpeechRepeat(key: GateSpeechKey, playCount: number, gapSeconds: number): Promise<GateSpeechRecord> {
  await ensureGateSpeechSchema();
  const times = parsePlayCount(playCount);
  const pause = parseGapSeconds(gapSeconds);
  const updated = await execute(
    `UPDATE tbl_gate_speech SET play_count = $2, gap_seconds = $3 WHERE scenario = $1`,
    [key, times, pause],
  );
  if (updated === 0) throw new Error('That alert was not found.');
  return savedClip(key);
}

export async function saveGateSpeechChimeCount(key: GateSpeechKey, chimeCount: number): Promise<GateSpeechRecord> {
  await ensureGateSpeechSchema();
  const times = parseChimeCount(chimeCount);
  const updated = await execute(
    `UPDATE tbl_gate_speech SET chime_count = $2 WHERE scenario = $1`,
    [key, times],
  );
  if (updated === 0) throw new Error('That alert was not found.');
  await rebuildAlertAudio(key);
  return savedClip(key);
}

export async function saveGateSpeechChime(key: GateSpeechKey, chime: string): Promise<GateSpeechRecord> {
  await ensureGateSpeechSchema();
  const chosen = storedChime(chime);
  const updated = await execute(
    `UPDATE tbl_gate_speech SET chime = $2 WHERE scenario = $1`,
    [key, chosen],
  );
  if (updated === 0) throw new Error('That alert was not found.');
  await rebuildAlertAudio(key);
  return savedClip(key);
}

export async function saveGateSpeechText(key: GateSpeechKey, text: string): Promise<GateSpeechRecord> {
  await ensureGateSpeechSchema();
  const speech = cleanSpeech(text);
  const updated = await execute(
    `UPDATE tbl_gate_speech SET speech_text = $2 WHERE scenario = $1`,
    [key, speech],
  );
  if (updated === 0) throw new Error('That alert was not found.');
  return savedClip(key);
}

async function savedClip(key: GateSpeechKey): Promise<GateSpeechRecord> {
  const rows = await listGateSpeech();
  const row = rows.find((item) => item.key === key);
  if (!row) throw new Error('That alert was not found.');
  return row;
}

async function speak(text: string, instructions: string, voice: GateSpeechVoice): Promise<Buffer> {
  const apiKey = process.env.OPENAI_API_KEY?.trim() ?? '';
  if (!apiKey) throw new Error('OPENAI_API_KEY is not set on this server.');
  const res = await fetch('https://api.openai.com/v1/audio/speech', {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${apiKey}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      model: SPEECH_MODEL,
      voice,
      input: text,
      instructions,
      response_format: 'mp3',
    }),
  });
  if (!res.ok) {
    const detail = (await res.text()).slice(0, 300);
    throw new Error(`Speech generation failed (${res.status}). ${detail}`);
  }
  const bytes = Buffer.from(await res.arrayBuffer());
  if (bytes.length === 0) throw new Error('Speech generation returned an empty file.');
  return bytes;
}

/**
 * Builds every alert that is set to play.
 * Speech and chime-and-text call the speech model, then mix the file from that row's chime.
 * Chime only rebuilds the chime file and does not call the speech model.
 * Nothing is left as it is.
 * Speech drafts and chime counts come from the page, so an unsaved count is included.
 */
export async function generateAllGateSpeech(
  items: { key?: unknown; text?: unknown; chimeCount?: unknown }[],
): Promise<{ clips: GateSpeechRecord[]; generated: number }> {
  await ensureGateSpeechSchema();
  const byKey = new Map(items.filter((item) => typeof item.key === 'string').map((item) => [item.key as string, item]));
  let generated = 0;
  for (const scenario of GATE_SPEECH_SCENARIOS) {
    const item = byKey.get(scenario.key);
    let clip = await savedClip(scenario.key);
    if (item && typeof item.chimeCount === 'number' && item.chimeCount !== clip.chimeCount && clip.chime !== GATE_SPEECH_CHIME_NONE) {
      try {
        clip = await saveGateSpeechChimeCount(scenario.key, item.chimeCount);
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        throw new Error(`${scenario.place}: ${message}`);
      }
    }
    if (clip.sound === 'off') continue;
    if (clip.sound === 'chime') {
      await rebuildAlertAudio(scenario.key);
      generated += 1;
      continue;
    }
    const text = typeof item?.text === 'string' ? item.text : clip.speechText;
    try {
      await generateGateSpeech(scenario.key, text);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      throw new Error(`${scenario.place}: ${message}`);
    }
    generated += 1;
  }
  return { clips: await listGateSpeech(), generated };
}

/**
 * Records the voice on this machine, then merges it with the row's chime into one mp3.
 * That mp3 is public/gate-speech/{key}.mp3. The phone plays that file and nothing else.
 */
export async function generateGateSpeech(key: GateSpeechKey, text: string): Promise<GateSpeechRecord> {
  await ensureGateSpeechSchema();
  const speech = cleanSpeech(text);
  const settings = await getGateSpeechSettings();
  const audio = await speak(speech, settings.instructions, settings.voice);
  const updated = await execute(
    `UPDATE tbl_gate_speech
     SET speech_text = $2, spoken_text = $2, spoken_prompt = $3, spoken_voice = $4, audio = $5, generated_at = (clock_timestamp() AT TIME ZONE 'UTC')
     WHERE scenario = $1`,
    [key, speech, settings.instructions, settings.voice, audio],
  );
  if (updated === 0) throw new Error('That alert was not found.');
  await rebuildAlertAudio(key);
  return savedClip(key);
}

export async function clearGateSpeechAudio(key: GateSpeechKey): Promise<GateSpeechRecord> {
  await ensureGateSpeechSchema();
  const updated = await execute(
    `UPDATE tbl_gate_speech
     SET audio = NULL, alert_audio = NULL, spoken_text = NULL, spoken_prompt = NULL, spoken_voice = NULL, generated_at = NULL
     WHERE scenario = $1`,
    [key],
  );
  if (updated === 0) throw new Error('That alert was not found.');
  await rebuildAlertAudio(key);
  return savedClip(key);
}

/**
 * The one mp3 for this alert. Built on this machine from the saved chime and the voice recording.
 * The public mp3 is that merged file. It is not a second sound the phone plays after a chime.
 * A chime with no speech yet is still a file, so the phone can play the chimes.
 * Speech with no chime is the speech file itself, not a second encode.
 */
async function rebuildAlertAudio(key: GateSpeechKey): Promise<Buffer | null> {
  await execute(`UPDATE tbl_gate_speech SET alert_audio = NULL WHERE scenario = $1`, [key]);
  await removeAlertFile(key);
  return ensureAlertAudio(key);
}

async function ensureAlertAudio(key: GateSpeechKey): Promise<Buffer | null> {
  const rows = await query<{
    chime: string | null;
    chime_count: number | null;
    sound: string | null;
    audio: unknown;
    alert_audio: unknown;
  }>(
    `SELECT chime, chime_count, sound, audio, alert_audio FROM tbl_gate_speech WHERE scenario = $1`,
    [key],
  );
  const row = rows[0];
  if (!row) return null;
  const sound = storedSound(row.sound);
  if (sound === 'off') {
    await removeAlertFile(key);
    return null;
  }
  const ready = asAudio(row.alert_audio);
  if (ready) {
    if ((await fileBytes(key)) !== ready.length) await writeAlertFile(key, ready);
    return ready;
  }
  const chimeId = isGateSpeechChime(row.chime?.trim() ?? '') ? row.chime?.trim() ?? GATE_SPEECH_CHIME_NONE : GATE_SPEECH_CHIME_NONE;
  const wantsChime = (sound === 'chime' || sound === 'both') && chimeId !== GATE_SPEECH_CHIME_NONE;
  const wantsSpeech = sound === 'speech' || sound === 'both';
  const speech = wantsSpeech ? asAudio(row.audio) : null;
  const filed = await readAlertFile(key);
  if (filed && !speech) {
    await execute(`UPDATE tbl_gate_speech SET alert_audio = $2 WHERE scenario = $1`, [key, filed]);
    return filed;
  }
  if (!wantsChime && speech) {
    await execute(`UPDATE tbl_gate_speech SET alert_audio = $2 WHERE scenario = $1`, [key, speech]);
    await writeAlertFile(key, speech);
    return speech;
  }
  if (!wantsChime && !speech) return null;
  let chimeWav: Buffer | null = null;
  if (wantsChime) {
    try {
      chimeWav = await fs.readFile(chimeWavPath(chimeId));
    } catch {
      throw new Error('That chime file is missing on the server.');
    }
  }
  const mixed = await buildAlertMp3({
    chimeWav,
    chimeCount: wantsChime ? storedChimeCount(row.chime_count) : 0,
    speech,
  });
  if (!mixed) return null;
  await execute(`UPDATE tbl_gate_speech SET alert_audio = $2 WHERE scenario = $1`, [key, mixed]);
  await writeAlertFile(key, mixed);
  return mixed;
}

/** Copies a merged clip that is already stored onto disk when the file there is still only the voice. */
async function publishStoredAlerts(): Promise<void> {
  const rows = await query<{ scenario: string; alert_audio: unknown }>(
    `SELECT scenario, alert_audio FROM tbl_gate_speech WHERE alert_audio IS NOT NULL`,
  );
  for (const row of rows) {
    if (!isGateSpeechKey(row.scenario)) continue;
    const audio = asAudio(row.alert_audio);
    if (audio && (await fileBytes(row.scenario)) !== audio.length) await writeAlertFile(row.scenario, audio);
  }
}

/** One chime as an mp3, for the admin Test button. The phone never plays the wav. */
export async function chimePreviewMp3(id: string): Promise<Buffer> {
  if (!isGateSpeechChime(id) || id === GATE_SPEECH_CHIME_NONE) throw new Error('Choose a chime.');
  const wav = await fs.readFile(chimeWavPath(id));
  const mp3 = await buildAlertMp3({ chimeWav: wav, chimeCount: 1, speech: null });
  if (!mp3) throw new Error('That chime could not be turned into a sound file.');
  return mp3;
}

/** The alert file the phone loops. Built on demand when a setting changed and the file is not stored yet. */
export async function readGateSpeechAudio(key: GateSpeechKey): Promise<Buffer | null> {
  await ensureGateSpeechSchema();
  return ensureAlertAudio(key);
}
