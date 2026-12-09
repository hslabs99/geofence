import type { Metadata, Viewport } from 'next';
import LocationServiceStatus from '@/components/LocationServiceStatus';
import { DriverPwa } from '@/components/driver/DriverPwa';
import { DriverRouteNav } from '@/components/driver/driver-nav';
import StartingServices from '@/components/driver/StartingServices';

export const viewport: Viewport = {
  width: 'device-width',
  initialScale: 1,
  viewportFit: 'cover',
  themeColor: '#1f9d55',
};

export const metadata: Metadata = {
  title: 'Driver',
  applicationName: 'Driver',
  description: 'Sign in with your truck ID',
  manifest: '/driver.webmanifest',
  appleWebApp: {
    capable: true,
    title: 'Driver',
    statusBarStyle: 'default',
  },
  icons: {
    icon: [
      { url: '/driver-icon/192', sizes: '192x192', type: 'image/png' },
      { url: '/driver-icon/512', sizes: '512x512', type: 'image/png' },
    ],
    apple: [{ url: '/driver-icon/180', sizes: '180x180', type: 'image/png' }],
  },
};

/** Phone frame for /driver only. Staff pages do not use this layout. */
export default function DriverLayout({ children }: { children: React.ReactNode }) {
  return (
    <DriverRouteNav>
      <DriverPwa />
      <div className="min-h-dvh bg-[#d5dee6] text-[#1c2430]">
        <div data-driver-frame className="relative mx-auto flex min-h-dvh w-full max-w-[430px] flex-col bg-[#f4f7f8] shadow-[0_0_0_1px_rgba(15,23,42,0.06)]">
          <StartingServices>
            <LocationServiceStatus variant="phone" />
            {children}
          </StartingServices>
        </div>
      </div>
    </DriverRouteNav>
  );
}
