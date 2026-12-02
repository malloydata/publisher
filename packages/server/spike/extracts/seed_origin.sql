CREATE EXTENSION IF NOT EXISTS citext;
DROP TABLE IF EXISTS public.orders;
CREATE TABLE public.orders (
  id bigint PRIMARY KEY,
  account_id bigint NOT NULL,
  name citext NOT NULL,
  amount numeric(12,2) NOT NULL
);
INSERT INTO public.orders VALUES
  (9007199254740993, 1, 'Acme', 100.25),
  (2, 1, 'ACME', 50.10),
  (3, 2, 'Globex', 10.00);
