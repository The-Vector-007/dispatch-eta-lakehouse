-- Operational store for the marketplace's three sides: consumers, merchants, dashers.
-- Debezium streams every change here into Kafka; see infra/debezium/register-connector.json.

CREATE TABLE consumers (
    consumer_id TEXT PRIMARY KEY,
    name        TEXT        NOT NULL,
    email       TEXT        NOT NULL UNIQUE,
    zone_id     TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE merchants (
    merchant_id             TEXT PRIMARY KEY,
    name                    TEXT        NOT NULL,
    cuisine_type            TEXT        NOT NULL,
    zone_id                 TEXT        NOT NULL,
    -- Seed value for the ETA model; the streaming job corrects it from observed prep times.
    prep_time_baseline_mins INTEGER     NOT NULL,
    is_active               BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE menu_items (
    item_id      TEXT PRIMARY KEY,
    merchant_id  TEXT           NOT NULL REFERENCES merchants (merchant_id),
    name         TEXT           NOT NULL,
    price        NUMERIC(10, 2) NOT NULL,
    is_available BOOLEAN        NOT NULL DEFAULT TRUE,
    created_at   TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE TABLE dashers (
    dasher_id    TEXT PRIMARY KEY,
    name         TEXT        NOT NULL,
    zone_id      TEXT        NOT NULL,
    vehicle_type TEXT        NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'AVAILABLE',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_consumers_zone ON consumers (zone_id);
CREATE INDEX idx_merchants_zone ON merchants (zone_id);
CREATE INDEX idx_menu_items_merchant ON menu_items (merchant_id);
CREATE INDEX idx_dashers_zone ON dashers (zone_id);

-- Without this, an UPDATE's CDC event carries no "before" image and Phase 2 has nothing
-- to diff against for change detection.
ALTER TABLE consumers  REPLICA IDENTITY FULL;
ALTER TABLE merchants  REPLICA IDENTITY FULL;
ALTER TABLE menu_items REPLICA IDENTITY FULL;
ALTER TABLE dashers    REPLICA IDENTITY FULL;

CREATE FUNCTION touch_updated_at() RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER consumers_touch  BEFORE UPDATE ON consumers
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER merchants_touch  BEFORE UPDATE ON merchants
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER menu_items_touch BEFORE UPDATE ON menu_items
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER dashers_touch    BEFORE UPDATE ON dashers
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

-- Seed data. IDs are stable and mirrored as constants in producers/stream_simulator.py.

INSERT INTO consumers (consumer_id, name, email, zone_id) VALUES
    ('c_001', 'Amara Osei',       'amara.osei@example.com',      'zone_001'),
    ('c_002', 'Dmitri Volkov',    'dmitri.volkov@example.com',   'zone_001'),
    ('c_003', 'Priya Raghunath',  'priya.r@example.com',         'zone_001'),
    ('c_004', 'Noah Lindqvist',   'noah.lindqvist@example.com',  'zone_002'),
    ('c_005', 'Fatima Al-Rashid', 'fatima.alrashid@example.com', 'zone_002'),
    ('c_006', 'Kenji Watanabe',   'kenji.watanabe@example.com',  'zone_002'),
    ('c_007', 'Sofia Marchetti',  'sofia.marchetti@example.com', 'zone_002'),
    ('c_008', 'Thabo Molefe',     'thabo.molefe@example.com',    'zone_003'),
    ('c_009', 'Elena Pavlova',    'elena.pavlova@example.com',   'zone_003'),
    ('c_010', 'Mateo Fernandez',  'mateo.fernandez@example.com', 'zone_003');

INSERT INTO merchants (merchant_id, name, cuisine_type, zone_id, prep_time_baseline_mins) VALUES
    ('m_001', 'Saffron & Smoke',   'indian',   'zone_001', 18),
    ('m_002', 'Pho Vietnam 88',    'vietnamese', 'zone_001', 12),
    ('m_003', 'Trattoria Nonna',   'italian',  'zone_002', 22),
    ('m_004', 'Seoul Fried',       'korean',   'zone_002', 15),
    ('m_005', 'Taqueria del Sol',  'mexican',  'zone_003', 10);

INSERT INTO menu_items (item_id, merchant_id, name, price) VALUES
    ('mi_001', 'm_001', 'Lamb Rogan Josh',        16.50),
    ('mi_002', 'm_001', 'Paneer Tikka Masala',    14.00),
    ('mi_003', 'm_001', 'Garlic Naan',             3.75),
    ('mi_004', 'm_002', 'Beef Pho',               13.25),
    ('mi_005', 'm_002', 'Crispy Spring Rolls',     6.50),
    ('mi_006', 'm_002', 'Vermicelli Bowl',        12.00),
    ('mi_007', 'm_003', 'Tagliatelle Bolognese',  19.00),
    ('mi_008', 'm_003', 'Margherita Pizza',       15.50),
    ('mi_009', 'm_003', 'Tiramisu',                8.25),
    ('mi_010', 'm_004', 'Korean Fried Chicken',   17.75),
    ('mi_011', 'm_004', 'Kimchi Pancake',          9.50),
    ('mi_012', 'm_004', 'Bibimbap',               14.25),
    ('mi_013', 'm_005', 'Carnitas Tacos',         11.00),
    ('mi_014', 'm_005', 'Al Pastor Burrito',      12.75),
    ('mi_015', 'm_005', 'Elote',                   5.00);

INSERT INTO dashers (dasher_id, name, zone_id, vehicle_type) VALUES
    ('d_001', 'Marcus Reed',      'zone_001', 'bicycle'),
    ('d_002', 'Yuki Tanaka',      'zone_001', 'scooter'),
    ('d_003', 'Omar Haddad',      'zone_001', 'car'),
    ('d_004', 'Lena Hoffmann',    'zone_002', 'bicycle'),
    ('d_005', 'Carlos Mendoza',   'zone_002', 'car'),
    ('d_006', 'Aisha Diallo',     'zone_002', 'scooter'),
    ('d_007', 'Liam Gallagher',   'zone_002', 'car'),
    ('d_008', 'Mei Lin',          'zone_003', 'bicycle'),
    ('d_009', 'Rafael Costa',     'zone_003', 'scooter'),
    ('d_010', 'Hannah Bergstrom', 'zone_003', 'car');
