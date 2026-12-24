-- Money is in cents. No foreign keys, so the workload can delete any row.
CREATE TABLE accounts (
    id      bigint PRIMARY KEY,
    owner   text   NOT NULL,
    balance bigint NOT NULL,
    status  text   NOT NULL
);

CREATE TABLE transfers (
    id           bigint PRIMARY KEY,
    from_account bigint NOT NULL,
    to_account   bigint NOT NULL,
    amount       bigint NOT NULL,
    note         text
);

-- Flink CDC needs the whole old row in the log. Set for every tool, so all read the same source.
ALTER TABLE accounts REPLICA IDENTITY FULL;
ALTER TABLE transfers REPLICA IDENTITY FULL;
