import { NextResponse } from 'next/server';
import { chimePreviewMp3 } from '@/lib/gate-speech';

/** One chime as an mp3, so the admin Test button does not play the wav the phone was refusing. */
export async function GET(request: Request) {
  try {
    const id = new URL(request.url).searchParams.get('id') ?? '';
    const audio = await chimePreviewMp3(id);
    return new NextResponse(new Uint8Array(audio), {
      headers: {
        'Content-Type': 'audio/mpeg',
        'Content-Length': String(audio.length),
        'Cache-Control': 'no-store',
      },
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    const status = /choose a chime|could not be turned/i.test(message) ? 400 : 500;
    return NextResponse.json({ error: message }, { status });
  }
}
