-- NULL inherits the tenant TCP ceiling; an explicit empty port list denies TCP.
ALTER TABLE projects ADD COLUMN egress TEXT CHECK (egress IS NULL OR json_valid(egress));
