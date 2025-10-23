// Script de inicialización de MongoDB para EVCharging
db = db.getSiblingDB('evcharging');

// Colección de Puntos de Recarga
db.createCollection('charging_points');
db.charging_points.createIndex({ cp_id: 1 }, { unique: true });

// Insertar CPs iniciales
db.charging_points.insertMany([
  {
    cp_id: 'CP001',
    location: 'Calle Mayor, 1 - Madrid',
    price_kwh: 0.35,
    state: 'DISCONNECTED',
    last_connection: null,
    total_supply_kwh: 0,
    total_revenue: 0,
    created_at: new Date()
  },
  {
    cp_id: 'CP002',
    location: 'Avenida Libertad, 45 - Barcelona',
    price_kwh: 0.32,
    state: 'DISCONNECTED',
    last_connection: null,
    total_supply_kwh: 0,
    total_revenue: 0,
    created_at: new Date()
  },
  {
    cp_id: 'CP003',
    location: 'Plaza España, 12 - Valencia',
    price_kwh: 0.30,
    state: 'DISCONNECTED',
    last_connection: null,
    total_supply_kwh: 0,
    total_revenue: 0,
    created_at: new Date()
  }
]);

// Colección de Conductores
db.createCollection('drivers');
db.drivers.createIndex({ driver_id: 1 }, { unique: true });

// Insertar conductores iniciales
db.drivers.insertMany([
  {
    driver_id: 'DRV001',
    name: 'Juan Pérez',
    email: 'juan.perez@example.com',
    total_consumption_kwh: 0,
    total_spent: 0,
    active_supply: null,
    created_at: new Date()
  },
  {
    driver_id: 'DRV002',
    name: 'María García',
    email: 'maria.garcia@example.com',
    total_consumption_kwh: 0,
    total_spent: 0,
    active_supply: null,
    created_at: new Date()
  }
]);

// Colección de Suministros (histórico)
db.createCollection('supplies');
db.supplies.createIndex({ supply_id: 1 }, { unique: true });
db.supplies.createIndex({ cp_id: 1 });
db.supplies.createIndex({ driver_id: 1 });
db.supplies.createIndex({ start_time: -1 });

// Colección de Eventos del sistema
db.createCollection('system_events');
db.system_events.createIndex({ timestamp: -1 });
db.system_events.createIndex({ event_type: 1 });
db.system_events.createIndex({ cp_id: 1 });

// Colección de Averías
db.createCollection('failures');
db.failures.createIndex({ cp_id: 1 });
db.failures.createIndex({ timestamp: -1 });
db.failures.createIndex({ resolved: 1 });

print('Base de datos EVCharging inicializada correctamente');
print('Puntos de recarga creados: 3');
print('Conductores creados: 2');