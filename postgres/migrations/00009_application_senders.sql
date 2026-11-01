-- +goose Up
-- application_senders holds the sender identity an operator saved in the console for an
-- application: the address mail comes from, its display name, the reply-to and the DKIM selector
-- the domain check looks up. A row replaces that application's sender settings in the apps file
-- as a whole; the relay and its credentials stay in the service's configuration. Nothing secret
-- lives here. application is immutable (it is the token audience).
CREATE TABLE application_senders (
    application   text        PRIMARY KEY,
    from_address  text        NOT NULL,
    from_name     text        NOT NULL DEFAULT '',
    reply_to      text        NOT NULL DEFAULT '',
    dkim_selector text        NOT NULL DEFAULT '',
    updated_at    timestamptz NOT NULL,
    updated_by    text        NOT NULL DEFAULT ''
);

-- +goose Down
DROP TABLE application_senders;
