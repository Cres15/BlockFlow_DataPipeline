import load

c = load.connect()
load.init_schema(c)
c.executescript("""
INSERT OR IGNORE INTO users(user_id, username) VALUES (1,'owner'),(2,'staff');
INSERT INTO stocks(size,quantity,unit,unit_price,updated_at,recorded_by)
SELECT 'CHB-4',5,'pcs',10,'2026-08-01 08:00:00',1
WHERE (SELECT COUNT(*) FROM stocks) = 0;
INSERT INTO stocks(size,quantity,unit,unit_price,updated_at,recorded_by)
SELECT 'CHB-5',5,'pcs',10,'2026-08-01 08:00:00',1
WHERE (SELECT COUNT(*) FROM stocks) = 1;
INSERT INTO stocks(size,quantity,unit,unit_price,updated_at,recorded_by)
SELECT 'CHB-6',5,'pcs',10,'2026-08-01 08:00:00',1
WHERE (SELECT COUNT(*) FROM stocks) = 2;
""")
c.commit()
print("seeded")
