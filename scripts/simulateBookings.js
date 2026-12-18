const API_BASE = process.env.API_URL || 'http://localhost:3000';

function parseArgs(argv) {
  const args = { count: 10, mode: 'normal' };
  for (const token of argv) {
    if (token.startsWith('--count=')) {
      args.count = Math.max(1, parseInt(token.split('=')[1], 10) || 10);
    } else if (token.startsWith('--mode=')) {
      args.mode = token.split('=')[1] || 'normal';
    }
  }
  return args;
}

function resolveFailureMode(mode, index) {
  if (mode === 'transient_once') return 'payment_transient_once';
  if (mode === 'transient') return 'payment_transient';
  if (mode === 'permanent') return 'payment_permanent';
  if (mode === 'mixed') {
    if (index % 5 === 0) return 'payment_transient_once';
    if (index % 7 === 0) return 'payment_permanent';
  }
  return null;
}

async function main() {
  const { count, mode } = parseArgs(process.argv.slice(2));
  console.log(`Sending ${count} booking requests to ${API_BASE} (mode=${mode})...`);

  const requests = Array.from({ length: count }, async (_, i) => {
    const simulateFailure = resolveFailureMode(mode, i + 1);
    const payload = {
      hotelId: i % 2 === 0 ? 'HTL-MUM-101' : 'HTL-DEL-202',
      roomType: i % 2 === 0 ? 'DELUXE_OCEAN_VIEW' : 'STANDARD_KING',
      rooms: 1,
      checkIn: '2026-12-24',
      checkOut: '2026-12-27',
      guests: 2,
      totalAmount: 360,
      currency: 'USD',
      customer: {
        name: `Guest ${i + 1}`,
        email: `guest${i + 1}@example.com`,
      },
      ...(simulateFailure ? { simulateFailure } : {}),
    };

    const res = await fetch(`${API_BASE}/api/bookings`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });

    const data = await res.json();
    return { status: res.status, ...data, simulateFailure };
  });

  const results = await Promise.all(requests);
  const accepted = results.filter((r) => r.status === 202).length;
  console.log(`Completed: ${accepted}/${count} accepted (202).`);
  console.log('Sample responses:', results.slice(0, 3));
}

main().catch((err) => {
  console.error('Simulation failed (is the StayFlow API running on port 3000?):', err.message);
  process.exitCode = 1;
});
