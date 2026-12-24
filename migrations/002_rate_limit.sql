-- When the next request may be sent, shared by all workers. 
-- One row per provider and rate-limited operation; 
-- workers create the rows as they need them.
CREATE TABLE rate_limit (
    provider   text NOT NULL,
    operation  text NOT NULL,  -- the provider's name for it, e.g. 'extract'
    next_at    timestamptz NOT NULL,
    PRIMARY KEY (provider, operation)
);
