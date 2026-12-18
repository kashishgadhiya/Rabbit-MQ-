const request = require('supertest');
const { createApp } = require('../src/server');

describe('StayFlow Express API', () => {
  function setupApp() {
    const bookings = new Map();
    const publishBooking = jest.fn().mockResolvedValue({ eventId: 'evt-created-1' });
    const cancelBooking = jest.fn().mockResolvedValue({ eventId: 'evt-cancel-1' });
    const checkAvailability = jest.fn().mockResolvedValue({
      hotelId: 'HTL-MUM-101',
      found: true,
      rooms: { STANDARD_KING: { total: 15, available: 15 } },
    });

    const app = createApp({
      bookings,
      publishBooking,
      cancelBooking,
      checkAvailability,
      isConnected: () => true,
    });

    return { app, bookings, publishBooking, cancelBooking, checkAvailability };
  }

  test('GET /health returns 200 when broker is connected', async () => {
    const { app } = setupApp();
    const res = await request(app).get('/health');
    expect(res.status).toBe(200);
    expect(res.body.rabbitmq).toBe('connected');
  });

  test('POST /api/bookings validates, stores PENDING booking, and returns 202', async () => {
    const { app, publishBooking } = setupApp();
    const res = await request(app)
      .post('/api/bookings')
      .set('x-correlation-id', 'req-corr-42')
      .send({
        hotelId: 'HTL-MUM-101',
        roomType: 'DELUXE_OCEAN_VIEW',
        checkIn: '2026-12-24',
        checkOut: '2026-12-27',
        totalAmount: 360,
        customer: { name: 'Riya Verma', email: 'riya@example.com' },
      });

    expect(res.status).toBe(202);
    expect(res.headers['x-correlation-id']).toBe('req-corr-42');
    expect(res.body.status).toBe('PENDING');
    expect(publishBooking).toHaveBeenCalledTimes(1);

    const getRes = await request(app).get(`/api/bookings/${res.body.bookingId}`);
    expect(getRes.status).toBe(200);
    expect(getRes.body.bookingId).toBe(res.body.bookingId);
  });

  test('GET /api/rooms/:hotelId/availability invokes RabbitMQ RPC checkAvailability', async () => {
    const { app, checkAvailability } = setupApp();
    const res = await request(app).get('/api/rooms/HTL-MUM-101/availability');

    expect(res.status).toBe(200);
    expect(res.body.found).toBe(true);
    expect(checkAvailability).toHaveBeenCalledWith(
      { action: 'CHECK_AVAILABILITY', hotelId: 'HTL-MUM-101', roomType: null },
      expect.any(String)
    );
  });
});
