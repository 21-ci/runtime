-- Public-ingress block (vulnerability auto-lock): JSON {reason, level, since}; NULL = not blocked.
ALTER TABLE services ADD COLUMN public_block TEXT CHECK (public_block IS NULL OR json_valid(public_block));
