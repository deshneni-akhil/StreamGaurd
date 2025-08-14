-- Create keyspace
CREATE KEYSPACE IF NOT EXISTS events
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Use keyspace
USE events;

-- Create events table
CREATE TABLE IF NOT EXISTS events (
  id UUID,
  source TEXT,
  event_type TEXT,
  timestamp TIMESTAMP,
  year_month TEXT,
  data TEXT,
  PRIMARY KEY ((year_month), timestamp, id)
) WITH CLUSTERING ORDER BY (timestamp DESC);

-- Create index on id for fast lookups
CREATE INDEX IF NOT EXISTS ON events (id);

-- Create index on source
CREATE INDEX IF NOT EXISTS ON events (source);

-- Create index on event_type
CREATE INDEX IF NOT EXISTS ON events (event_type);

-- Create event_counts_by_type table for analytics
CREATE TABLE IF NOT EXISTS event_counts_by_type (
  date TEXT,
  hour INT,
  event_type TEXT,
  source TEXT,
  count COUNTER,
  PRIMARY KEY ((date, hour), event_type, source)
);

-- Create event_counts_by_source table for analytics
CREATE TABLE IF NOT EXISTS event_counts_by_source (
  date TEXT,
  hour INT,
  source TEXT,
  count COUNTER,
  PRIMARY KEY ((date, hour), source)
);
