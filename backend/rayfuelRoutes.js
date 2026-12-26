const express = require('express');
const mysql = require('mysql2/promise');

const router = express.Router();

const pool = mysql.createPool({
  host: process.env.RAYFUEL_DB_HOST || '127.0.0.1',
  port: Number(process.env.RAYFUEL_DB_PORT || 3306),
  user: process.env.RAYFUEL_DB_USER || 'root',
  password: process.env.RAYFUEL_DB_PASSWORD || 'SvmErp_Aws_2026!',
  database: process.env.RAYFUEL_DB_NAME || 'ray_fuel_db',
  waitForConnections: true,
  connectionLimit: 5,
});

async function recalculateLedger(conn) {
  const [cfgRows] = await conn.query('SELECT * FROM ray_config WHERE id = 1');
  if (!cfgRows.length) throw new Error('ray_config missing');
  const cfg = cfgRows[0];

  const [events] = await conn.query('SELECT * FROM ray_events ORDER BY odo ASC, id ASC');

  let prevOdo = Number(cfg.start_odo);
  let fuel = Number(cfg.initial_fuel);
  const tankCap = Number(cfg.tank_capacity) || 5;
  let estMileage = Number(cfg.initial_mileage) || 30.56;
  let hasFullBaseline = false;
  let lastFullOdo = Number(cfg.start_odo);
  let pumpLitersSinceFull = 0;

  for (const ev of events) {
    const odo = Number(ev.odo);
    const refill = Number(ev.refill_liters || 0);
    const fullRefill = Boolean(ev.full_refill);
    const dist = Math.max(0, odo - prevOdo);
    const consumed = dist / estMileage;

    let measuredMileage = null;
    if (fullRefill) {
      fuel = tankCap;
      const cycleDist = odo - lastFullOdo;
      const totalPumped = pumpLitersSinceFull + refill;
      if (hasFullBaseline && cycleDist > 5 && totalPumped > 0.1) {
        measuredMileage = Number((cycleDist / totalPumped).toFixed(2));
        estMileage = measuredMileage;
      }
      hasFullBaseline = true;
      lastFullOdo = odo;
      pumpLitersSinceFull = 0;
    } else {
      // Apply consumption and refill together before clamping at 0..tankCap so
      // logging a ride + refill together later never loses fuel by clamping at 0 early.
      fuel = Math.max(0, Math.min(tankCap, fuel - consumed + refill));
      if (hasFullBaseline) {
        pumpLitersSinceFull += refill;
      }
    }

    await conn.query(
      'UPDATE ray_events SET distance = ?, fuel_consumed = ?, fuel_after = ?, mileage_estimate = ?, measured_mileage = ? WHERE id = ?',
      [dist, consumed, fuel, estMileage, measuredMileage, ev.id]
    );

    prevOdo = odo;
  }
}

async function buildFullState(conn) {
  const [cfgRows] = await conn.query('SELECT * FROM ray_config WHERE id = 1');
  const cfg = cfgRows[0];
  const [events] = await conn.query('SELECT * FROM ray_events ORDER BY odo ASC, id ASC');
  const [trips] = await conn.query('SELECT * FROM ray_trips ORDER BY id ASC');

  const lastEv = events[events.length - 1];
  const lastOdo = lastEv ? Number(lastEv.odo) : Number(cfg.start_odo);
  const fuel = lastEv ? Number(lastEv.fuel_after) : Number(cfg.initial_fuel);

  const measuredList = events.filter((e) => e.measured_mileage !== null);
  const currentMileage = measuredList.length
    ? Number((measuredList.reduce((a, b) => a + Number(b.measured_mileage), 0) / measuredList.length).toFixed(2))
    : Number(cfg.initial_mileage);

  const totalDistance = events.reduce((s, e) => s + Number(e.distance || 0), 0);
  const totalRefilled = events.reduce((s, e) => s + Number(e.refill_liters || 0), 0);
  const totalSpent = events.reduce((s, e) => s + Number(e.amount || 0), 0);

  let activeTrip = null;
  if (cfg.active_trip_json) {
    activeTrip = typeof cfg.active_trip_json === 'string'
      ? JSON.parse(cfg.active_trip_json)
      : cfg.active_trip_json;
  }

  const now = new Date();
  const ym = now.toISOString().slice(0, 7);
  const monthEvs = events.filter((e) => String(e.event_date).startsWith(ym));
  const monthDistance = monthEvs.reduce((a, e) => a + Number(e.distance || 0), 0);
  const monthSpent = monthEvs.reduce((a, e) => a + Number(e.amount || 0), 0);
  const monthRefilled = monthEvs.reduce((a, e) => a + Number(e.refill_liters || 0), 0);

  const firstTs = events.length ? new Date(events[0].event_date).getTime() : Date.now();
  const spanDays = Math.max(1, (Date.now() - firstTs) / (1000 * 60 * 60 * 24));
  const avgDailyKm = totalDistance / spanDays;
  const usableKm = Math.max(0, fuel - Number(cfg.reserve_liters)) * currentMileage;
  const safeDaysLeft = avgDailyKm > 0.5 ? usableKm / avgDailyKm : 0;
  const costPerKm = currentMileage > 0 ? Number(cfg.petrol_rate) / currentMileage : 0;
  const serviceOdo = Number(cfg.service_odo || 60000);
  const serviceRemainingKm = serviceOdo - lastOdo;

  return {
    setup: {
      startOdo: Number(cfg.start_odo),
      initialFuel: Number(cfg.initial_fuel),
      initialMileage: Number(cfg.initial_mileage),
      reserve: Number(cfg.reserve_liters),
      tankCapacity: Number(cfg.tank_capacity),
      petrolRate: Number(cfg.petrol_rate),
      serviceOdo,
    },
    lastOdo,
    fuel,
    currentMileage,
    activeTrip,
    insights: {
      totalDistance: Number(totalDistance.toFixed(1)),
      totalRefilled: Number(totalRefilled.toFixed(2)),
      totalSpent: Number(totalSpent.toFixed(2)),
      estimatedRangeKm: Number((fuel * currentMileage).toFixed(1)),
      usableRangeKm: Number(usableKm.toFixed(1)),
      monthDistance: Number(monthDistance.toFixed(1)),
      monthSpent: Number(monthSpent.toFixed(2)),
      monthRefilled: Number(monthRefilled.toFixed(2)),
      avgDailyKm: Number(avgDailyKm.toFixed(1)),
      safeDaysLeft: Number(safeDaysLeft.toFixed(1)),
      costPerKm: Number(costPerKm.toFixed(2)),
      serviceRemainingKm: Number(serviceRemainingKm.toFixed(1)),
    },
    events: events.map((e) => ({
      id: e.id,
      date: e.event_date,
      odo: Number(e.odo),
      distance: Number(e.distance),
      refill: Number(e.refill_liters),
      fullRefill: Boolean(e.full_refill),
      fuelAfter: Number(e.fuel_after),
      mileageEstimate: Number(e.mileage_estimate),
      measuredMileage: e.measured_mileage !== null ? Number(e.measured_mileage) : null,
      rate: e.rate !== null ? Number(e.rate) : null,
      amount: e.amount !== null ? Number(e.amount) : null,
      fuelConsumed: Number(e.fuel_consumed),
      isTrip: Boolean(e.is_trip),
      tripTotalDistance: e.trip_total_distance !== null ? Number(e.trip_total_distance) : null,
      note: e.note || null,
    })),
    trips: trips.map((t) => ({
      id: t.id,
      startDate: t.start_date,
      endDate: t.end_date,
      startOdo: Number(t.start_odo),
      endOdo: Number(t.end_odo),
      distance: Number(t.distance),
      fuelUsed: Number(t.fuel_used),
      cost: Number(t.cost),
    })),
  };
}

router.get('/state', async (req, res) => {
  const conn = await pool.getConnection();
  try {
    const state = await buildFullState(conn);
    res.json({ success: true, state });
  } catch (err) {
    console.error('rayfuel GET /state error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    conn.release();
  }
});

router.post('/events', async (req, res) => {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const { odo, refill = 0, fullRefill = false, rate = null, amount = null, note = null, date } = req.body || {};
    const numOdo = Number(odo);
    if (!Number.isFinite(numOdo) || numOdo <= 0) {
      await conn.rollback();
      return res.status(400).json({ error: 'Valid odometer reading is required.' });
    }

    const [lastRows] = await conn.query('SELECT odo FROM ray_events ORDER BY odo DESC, id DESC LIMIT 1');
    const [cfgRows] = await conn.query('SELECT start_odo FROM ray_config WHERE id = 1');
    const minOdo = lastRows.length ? Number(lastRows[0].odo) : Number(cfgRows[0].start_odo);
    if (numOdo < minOdo) {
      await conn.rollback();
      return res.status(400).json({ error: `Odometer (${numOdo}) cannot be less than last reading (${minOdo}).` });
    }

    const eventDate = date || new Date().toISOString();
    await conn.query(
      'INSERT INTO ray_events (event_date, odo, refill_liters, full_refill, rate, amount, note) VALUES (?, ?, ?, ?, ?, ?, ?)',
      [eventDate, numOdo, Number(refill) || 0, fullRefill ? 1 : 0, rate !== null && rate !== '' ? Number(rate) : null, amount !== null && amount !== '' ? Number(amount) : null, note || null]
    );

    if (rate !== null && rate !== '' && Number(rate) > 0) {
      await conn.query('UPDATE ray_config SET petrol_rate = ? WHERE id = 1', [Number(rate)]);
    }

    await recalculateLedger(conn);
    await conn.commit();
    const state = await buildFullState(conn);
    res.json({ success: true, state });
  } catch (err) {
    await conn.rollback();
    console.error('rayfuel POST /events error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    conn.release();
  }
});

router.put('/events/:id', async (req, res) => {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const id = Number(req.params.id);
    const { odo, refill = 0, fullRefill = false, rate = null, amount = null, note = null } = req.body || {};
    const numOdo = Number(odo);
    if (!Number.isFinite(numOdo) || numOdo <= 0) {
      await conn.rollback();
      return res.status(400).json({ error: 'Valid odometer reading is required.' });
    }
    await conn.query(
      'UPDATE ray_events SET odo = ?, refill_liters = ?, full_refill = ?, rate = ?, amount = ?, note = ? WHERE id = ?',
      [numOdo, Number(refill) || 0, fullRefill ? 1 : 0, rate !== null && rate !== '' ? Number(rate) : null, amount !== null && amount !== '' ? Number(amount) : null, note || null, id]
    );
    await recalculateLedger(conn);
    await conn.commit();
    const state = await buildFullState(conn);
    res.json({ success: true, state });
  } catch (err) {
    await conn.rollback();
    console.error('rayfuel PUT /events/:id error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    conn.release();
  }
});

router.delete('/events/:id', async (req, res) => {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const id = Number(req.params.id);
    await conn.query('DELETE FROM ray_events WHERE id = ?', [id]);
    await recalculateLedger(conn);
    await conn.commit();
    const state = await buildFullState(conn);
    res.json({ success: true, state });
  } catch (err) {
    await conn.rollback();
    console.error('rayfuel DELETE /events/:id error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    conn.release();
  }
});

router.post('/undo', async (req, res) => {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const [lastRows] = await conn.query('SELECT * FROM ray_events ORDER BY id DESC LIMIT 1');
    if (!lastRows.length) {
      await conn.rollback();
      return res.status(400).json({ error: 'No events left to undo.' });
    }
    const lastEv = lastRows[0];
    await conn.query('DELETE FROM ray_events WHERE id = ?', [lastEv.id]);
    if (lastEv.is_trip) {
      await conn.query('DELETE FROM ray_trips ORDER BY id DESC LIMIT 1');
    }
    await recalculateLedger(conn);
    await conn.commit();
    const state = await buildFullState(conn);
    res.json({ success: true, undoneEvent: lastEv, state });
  } catch (err) {
    await conn.rollback();
    console.error('rayfuel POST /undo error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    conn.release();
  }
});

router.post('/trips/start', async (req, res) => {
  const conn = await pool.getConnection();
  try {
    const [lastRows] = await conn.query('SELECT odo FROM ray_events ORDER BY odo DESC, id DESC LIMIT 1');
    const [cfgRows] = await conn.query('SELECT start_odo FROM ray_config WHERE id = 1');
    const currentOdo = lastRows.length ? Number(lastRows[0].odo) : Number(cfgRows[0].start_odo);
    const activeTrip = {
      startDate: new Date().toISOString(),
      startOdo: req.body && req.body.startOdo ? Number(req.body.startOdo) : currentOdo,
    };
    await conn.query('UPDATE ray_config SET active_trip_json = ? WHERE id = 1', [JSON.stringify(activeTrip)]);
    const state = await buildFullState(conn);
    res.json({ success: true, state });
  } catch (err) {
    console.error('rayfuel POST /trips/start error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    conn.release();
  }
});

router.post('/trips/end', async (req, res) => {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const [cfgRows] = await conn.query('SELECT * FROM ray_config WHERE id = 1');
    const cfg = cfgRows[0];
    if (!cfg.active_trip_json) {
      await conn.rollback();
      return res.status(400).json({ error: 'No active trip found.' });
    }
    const activeTrip = typeof cfg.active_trip_json === 'string'
      ? JSON.parse(cfg.active_trip_json)
      : cfg.active_trip_json;

    const endOdo = Number(req.body && req.body.odo);
    if (!Number.isFinite(endOdo) || endOdo < Number(activeTrip.startOdo)) {
      await conn.rollback();
      return res.status(400).json({ error: 'End odometer must be >= trip start odometer.' });
    }

    const tripDist = Math.max(0, endOdo - Number(activeTrip.startOdo));
    const estMileage = Number(cfg.initial_mileage) || 30.56;
    const tripFuelUsed = tripDist / estMileage;
    const tripCost = tripFuelUsed * (Number(cfg.petrol_rate) || 103);
    const endDate = new Date().toISOString();

    await conn.query(
      'INSERT INTO ray_trips (start_date, end_date, start_odo, end_odo, distance, fuel_used, cost) VALUES (?, ?, ?, ?, ?, ?, ?)',
      [activeTrip.startDate, endDate, activeTrip.startOdo, endOdo, tripDist, tripFuelUsed, tripCost]
    );

    // Log event using real odo (recalculateLedger only deducts delta from lastOdo!)
    await conn.query(
      'INSERT INTO ray_events (event_date, odo, refill_liters, full_refill, is_trip, trip_total_distance, note) VALUES (?, ?, 0, 0, 1, ?, ?)',
      [endDate, endOdo, tripDist, `Trip: ${activeTrip.startOdo} -> ${endOdo}`]
    );

    await conn.query('UPDATE ray_config SET active_trip_json = NULL WHERE id = 1');
    await recalculateLedger(conn);
    await conn.commit();
    const state = await buildFullState(conn);
    res.json({ success: true, state });
  } catch (err) {
    await conn.rollback();
    console.error('rayfuel POST /trips/end error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    conn.release();
  }
});

router.put('/config', async (req, res) => {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const { tankCapacity, petrolRate, initialMileage, reserve, serviceOdo } = req.body || {};
    await conn.query(
      'UPDATE ray_config SET tank_capacity = COALESCE(?, tank_capacity), petrol_rate = COALESCE(?, petrol_rate), initial_mileage = COALESCE(?, initial_mileage), reserve_liters = COALESCE(?, reserve_liters), service_odo = COALESCE(?, service_odo) WHERE id = 1',
      [
        tankCapacity ? Number(tankCapacity) : null,
        petrolRate ? Number(petrolRate) : null,
        initialMileage ? Number(initialMileage) : null,
        reserve !== undefined && reserve !== '' ? Number(reserve) : null,
        serviceOdo ? Number(serviceOdo) : null,
      ]
    );
    await recalculateLedger(conn);
    await conn.commit();
    const state = await buildFullState(conn);
    res.json({ success: true, state });
  } catch (err) {
    await conn.rollback();
    console.error('rayfuel PUT /config error:', err);
    res.status(500).json({ error: err.message });
  } finally {
    conn.release();
  }
});

module.exports = { router, pool, recalculateLedger };
