import type { Metadata } from 'next';
import { DriverInstall } from '@/components/driver/DriverInstall';

export const metadata: Metadata = {
  title: 'Driver',
  description: 'Add Driver to the home screen, then sign in with your truck ID.',
};

export default function DriverInstallPage() {
  return <DriverInstall />;
}
