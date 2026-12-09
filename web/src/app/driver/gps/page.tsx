'use client';

import { Suspense } from 'react';
import DriverGpsStatus from '@/components/driver/DriverGpsStatus';

export default function DriverGpsPage() {
  return (
    <Suspense fallback={<p className="px-5 pt-6 text-base text-[#667085]">Opening GPS status…</p>}>
      <DriverGpsStatus />
    </Suspense>
  );
}
