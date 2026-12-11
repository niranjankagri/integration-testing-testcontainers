-- Counting orders that wait too long for their payment reads only the waiting ones.

CREATE INDEX orders_waiting_for_payment ON orders (created_at) WHERE status = 'PLACED';
