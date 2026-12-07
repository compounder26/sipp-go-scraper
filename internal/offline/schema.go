package offline

// This is the process-v2 schema shared with the reference exporter. Differential
// tests compare column order, declared types, and every stored row.
const schemaSQL = `
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS cases(case_id TEXT PRIMARY KEY,case_number TEXT NOT NULL,court_name TEXT,
 court_type TEXT,classification TEXT,registration_date TEXT,source_url TEXT);
CREATE TABLE IF NOT EXISTS inputs(path TEXT PRIMARY KEY,sha256 TEXT NOT NULL,version TEXT NOT NULL,processed_utc TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS listing_observations(listing_observation_id TEXT PRIMARY KEY,case_id TEXT NOT NULL,
 observed_at TEXT,listing_status TEXT,source_path TEXT);
CREATE INDEX IF NOT EXISTS listings_case_time ON listing_observations(case_id,observed_at);
CREATE TABLE IF NOT EXISTS source_status(source_id TEXT PRIMARY KEY,case_id TEXT NOT NULL,kind TEXT NOT NULL,
 observed_at TEXT,origin TEXT NOT NULL,status TEXT NOT NULL,source_url TEXT,body_sha256 TEXT,source_path TEXT,
 row_count INTEGER NOT NULL,quality_flags TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS sources_case_time ON source_status(case_id,kind,observed_at);
CREATE TABLE IF NOT EXISTS cost_transactions(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,table_index INTEGER,ledger_stage TEXT,ledger_heading TEXT,row_number INTEGER,transaction_date TEXT,description TEXT,income_idr INTEGER,
 expense_idr INTEGER,balance_idr INTEGER,transaction_type TEXT,observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS history_events(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,row_number INTEGER,event_date TEXT,phase TEXT,process TEXT,event_type TEXT,
 occurrence_status TEXT,observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS hearing_schedule(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,row_number INTEGER,scheduled_date TEXT,time_text TEXT,start_time TEXT,end_time TEXT,
 agenda TEXT,room_parties TEXT,postponement_reason TEXT,occurrence_status TEXT,actual_date TEXT,
 observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS judge_appointments(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,seat_ordinal INTEGER,appointment_date TEXT,role TEXT,active_at_observation INTEGER,
 observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS first_hearing_settings(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,row_number INTEGER,setting_date TEXT,scheduled_date TEXT,observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS decision_dates(row_id TEXT PRIMARY KEY,event_key TEXT,source_id TEXT NOT NULL,
 case_id TEXT NOT NULL,decision_date TEXT,label TEXT,eligible_date INTEGER,observed_at TEXT,quality_flags TEXT);
CREATE TABLE IF NOT EXISTS quality_events(quality_id TEXT PRIMARY KEY,case_id TEXT,source_path TEXT,code TEXT,message TEXT);
`
