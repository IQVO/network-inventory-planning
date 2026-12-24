-- A withheld dispatch demand is remembered (ADR 0026).
--
-- A TransferPicked fact that arrives while the dispatch leg is not
-- configured still moves the transfer to PICKED, but no dispatch demand is
-- released. dispatch_withheld records that the demand is owed, so the
-- withheld-dispatch sweep can release it once the leg is configured. The
-- partial index keeps the sweep's read to the (normally empty) owed set.

ALTER TABLE inter_warehouse_transfer
    ADD COLUMN dispatch_withheld BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX inter_warehouse_transfer_dispatch_withheld_idx
    ON inter_warehouse_transfer (transfer_id)
    WHERE dispatch_withheld AND state = 'PICKED';
