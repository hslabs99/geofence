-- Season on harvested jobs. Existing rows are the 2026 season.
-- custom_fields keeps the VWork custom-field JSON that is not already its own column.
ALTER TABLE tbl_vworkjobs ADD COLUMN IF NOT EXISTS season integer;
ALTER TABLE tbl_vworkjobs ADD COLUMN IF NOT EXISTS custom_fields text;
UPDATE tbl_vworkjobs SET season = 2026 WHERE season IS NULL;
