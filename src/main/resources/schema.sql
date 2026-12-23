CREATE TABLE events (
  id BIGINT PRIMARY KEY,
  title VARCHAR(100) NOT NULL,
  remaining INT NOT NULL CHECK (remaining >= 0)
);
CREATE TABLE orders (
  id CHAR(36) PRIMARY KEY,
  event_id BIGINT NOT NULL,
  buyer BIGINT NOT NULL,
  state VARCHAR(16) NOT NULL,
  ticket_code CHAR(36) UNIQUE,
  UNIQUE (event_id,buyer)
);
CREATE TABLE outbox (
  seq BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_id CHAR(36) NOT NULL UNIQUE
);
INSERT INTO events VALUES (1,'Campus Jazz Night',1000),(2,'Concurrency Lab',100);
