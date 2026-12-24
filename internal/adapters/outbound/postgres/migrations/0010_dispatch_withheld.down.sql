DROP INDEX IF EXISTS inter_warehouse_transfer_dispatch_withheld_idx;

ALTER TABLE inter_warehouse_transfer
    DROP COLUMN IF EXISTS dispatch_withheld;
