-- websub subscription storage.
--
-- Run this if your deployment manages migrations itself, and construct the
-- store with websubpostgres.WithoutSchema(). Otherwise the store applies it
-- on startup.
--
-- This file must stay identical to websubpostgres.Schema(DefaultTable); a
-- test asserts it.

CREATE TABLE IF NOT EXISTS websub_subscriptions (
	topic      text        NOT NULL,
	callback   text        NOT NULL,
	hub        text        NOT NULL DEFAULT '',
	secret     text        NOT NULL DEFAULT '',
	lease_ns   bigint      NOT NULL DEFAULT 0,
	expires_at timestamptz,
	state      smallint    NOT NULL DEFAULT 0,
	PRIMARY KEY (topic, callback)
);

-- Every publish lists a topic's subscribers, and the sweep for expired
-- leases scans by expiry. Those are the only two access patterns.
CREATE INDEX IF NOT EXISTS websub_subscriptions_expires_at ON websub_subscriptions (expires_at) WHERE expires_at IS NOT NULL;
