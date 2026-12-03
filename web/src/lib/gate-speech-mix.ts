import { Mp3Encoder } from '@breezystack/lamejs';
import { MPEGDecoder } from 'mpg123-decoder';

/** One rate for the file the phone plays. Chimes are already 44.1 kHz. Speech is resampled up to it. */
const RATE = 44100;
/** Quiet between repeated chimes so three plays are three strikes, not one smear. */
const CHIME_GAP_SECONDS = 0.22;
/** Quiet after the last chime, before the speech starts. */
const SPEECH_GAP_SECONDS = 0.35;

type Pcm = { samples: Float32Array; sampleRate: number };

let decoder: MPEGDecoder | null = null;

async function mpegDecoder(): Promise<MPEGDecoder> {
  if (!decoder) {
    decoder = new MPEGDecoder();
    await decoder.ready;
  }
  await decoder.reset();
  return decoder;
}

/**
 * The chime wavs are standard 16-bit PCM. Browsers still refuse them when a second
 * Audio element starts them beside the speech mp3, outside a tap. This builds one mp3
 * the phone can play the same way it already plays speech.
 */
export async function buildAlertMp3(input: {
  chimeWav: Buffer | null;
  chimeCount: number;
  speech: Buffer | null;
}): Promise<Buffer | null> {
  const parts: Float32Array[] = [];
  const repeats = Math.max(0, Math.floor(input.chimeCount));
  if (input.chimeWav && repeats > 0) {
    const chime = wavToMono(input.chimeWav);
    const gap = silence(CHIME_GAP_SECONDS);
    for (let i = 0; i < repeats; i++) {
      if (i > 0) parts.push(gap);
      parts.push(chime);
    }
  }
  if (input.speech && input.speech.length > 0) {
    const spoken = await speechToMono(input.speech);
    if (parts.length > 0) parts.push(silence(SPEECH_GAP_SECONDS));
    parts.push(spoken);
  }
  if (parts.length === 0) return null;
  return encodeMp3(floatToInt16(concatFloat(parts)));
}

function silence(seconds: number): Float32Array {
  return new Float32Array(Math.max(1, Math.round(RATE * seconds)));
}

function concatFloat(parts: Float32Array[]): Float32Array {
  let length = 0;
  for (const part of parts) length += part.length;
  const out = new Float32Array(length);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

function floatToInt16(input: Float32Array): Int16Array {
  const out = new Int16Array(input.length);
  for (let i = 0; i < input.length; i++) {
    const sample = Math.max(-1, Math.min(1, input[i] ?? 0));
    out[i] = sample < 0 ? Math.round(sample * 0x8000) : Math.round(sample * 0x7fff);
  }
  return out;
}

function encodeMp3(samples: Int16Array): Buffer {
  const encoder = new Mp3Encoder(1, RATE, 128);
  const block = 1152;
  const parts: Uint8Array[] = [];
  for (let i = 0; i < samples.length; i += block) {
    const slice = samples.subarray(i, Math.min(samples.length, i + block));
    const encoded = encoder.encodeBuffer(slice);
    if (encoded.length > 0) parts.push(encoded);
  }
  const tail = encoder.flush();
  if (tail.length > 0) parts.push(tail);
  const bytes = parts.reduce((sum, part) => sum + part.length, 0);
  const out = Buffer.allocUnsafe(bytes);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  if (out.length === 0) throw new Error('The alert file came out empty.');
  return out;
}

function wavToMono(bytes: Buffer): Float32Array {
  const pcm = parseWav(bytes);
  return resample(pcmToFloat(pcm), pcm.sampleRate, RATE);
}

async function speechToMono(bytes: Buffer): Promise<Float32Array> {
  if (bytes.toString('ascii', 0, 4) === 'RIFF') return wavToMono(bytes);
  const mpeg = await mpegDecoder();
  const decoded = mpeg.decode(new Uint8Array(bytes));
  const channels = decoded.channelData.filter((channel) => channel.length > 0);
  if (channels.length === 0 || !decoded.sampleRate) throw new Error('The speech file could not be read.');
  const length = channels[0]?.length ?? 0;
  const mono = new Float32Array(length);
  for (let i = 0; i < length; i++) {
    let sum = 0;
    for (const channel of channels) sum += channel[i] ?? 0;
    mono[i] = sum / channels.length;
  }
  return resample(mono, decoded.sampleRate, RATE);
}

function parseWav(bytes: Buffer): Pcm & { channels: number } {
  if (bytes.toString('ascii', 0, 4) !== 'RIFF' || bytes.toString('ascii', 8, 12) !== 'WAVE') {
    throw new Error('That chime is not a wav file.');
  }
  let offset = 12;
  let sampleRate = 0;
  let channels = 0;
  let bits = 0;
  let data: Buffer | null = null;
  while (offset + 8 <= bytes.length) {
    const id = bytes.toString('ascii', offset, offset + 4);
    const size = bytes.readUInt32LE(offset + 4);
    const start = offset + 8;
    if (id === 'fmt ') {
      const format = bytes.readUInt16LE(start);
      channels = bytes.readUInt16LE(start + 2);
      sampleRate = bytes.readUInt32LE(start + 4);
      bits = bytes.readUInt16LE(start + 14);
      if (format !== 1 || bits !== 16) throw new Error('Chime wavs have to be 16-bit PCM.');
    } else if (id === 'data') {
      data = bytes.subarray(start, Math.min(bytes.length, start + size));
    }
    offset = start + size + (size % 2);
  }
  if (!data || !sampleRate || !channels) throw new Error('That chime wav has no audio.');
  const copy = Buffer.from(data);
  const pcm = new Int16Array(copy.buffer, copy.byteOffset, Math.floor(copy.length / 2));
  return { samples: pcmToFloat({ samples: floatFromInt16(pcm), channels }), sampleRate, channels: 1 };
}

function floatFromInt16(pcm: Int16Array): Float32Array {
  const out = new Float32Array(pcm.length);
  for (let i = 0; i < pcm.length; i++) out[i] = (pcm[i] ?? 0) / 32768;
  return out;
}

function pcmToFloat(pcm: { samples: Float32Array; channels: number }): Float32Array {
  if (pcm.channels <= 1) return pcm.samples;
  const frames = Math.floor(pcm.samples.length / pcm.channels);
  const out = new Float32Array(frames);
  for (let i = 0; i < frames; i++) {
    let sum = 0;
    for (let channel = 0; channel < pcm.channels; channel++) sum += pcm.samples[i * pcm.channels + channel] ?? 0;
    out[i] = sum / pcm.channels;
  }
  return out;
}

function resample(input: Float32Array, from: number, to: number): Float32Array {
  if (from === to || input.length === 0) return input;
  const length = Math.max(1, Math.round((input.length * to) / from));
  const out = new Float32Array(length);
  const scale = (input.length - 1) / Math.max(1, length - 1);
  for (let i = 0; i < length; i++) {
    const pos = i * scale;
    const left = Math.floor(pos);
    const right = Math.min(input.length - 1, left + 1);
    const mix = pos - left;
    out[i] = (input[left] ?? 0) * (1 - mix) + (input[right] ?? 0) * mix;
  }
  return out;
}
