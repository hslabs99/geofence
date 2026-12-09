import { ImageResponse } from 'next/og';

const SIZES = new Set([180, 192, 512]);

/** Home-screen icon for the driver phone app. */
export async function GET(_request: Request, { params }: { params: Promise<{ size: string }> }) {
  const { size } = await params;
  const px = Number(size);
  if (!SIZES.has(px)) return new Response('Not found', { status: 404 });

  return new ImageResponse(
    (
      <div
        style={{
          width: '100%',
          height: '100%',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          background: '#1f9d55',
          color: 'white',
          fontSize: Math.round(px * 0.46),
          fontWeight: 700,
        }}
      >
        D
      </div>
    ),
    { width: px, height: px },
  );
}
