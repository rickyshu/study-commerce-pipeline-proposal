CREATE TABLE IF NOT EXISTS progress (
    topic text, batch text, snapshot text, checksum text NOT NULL,
    total bigint NOT NULL, confirmed bigint NOT NULL DEFAULT 0,
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY(topic,batch,snapshot), CHECK (confirmed BETWEEN 0 AND total)
);
CREATE TABLE IF NOT EXISTS receipts (
    topic text, part int, pos bigint, event_id text, payload jsonb,
    reason text, received_at timestamptz DEFAULT now(),
    PRIMARY KEY(topic,part,pos)
);
CREATE TABLE IF NOT EXISTS events (
    topic text, event_id text, payload jsonb NOT NULL,
    PRIMARY KEY(topic,event_id)
);
CREATE OR REPLACE VIEW conflicts AS
 SELECT r.* FROM receipts r JOIN events e USING(topic,event_id)
 WHERE r.payload <> e.payload;
