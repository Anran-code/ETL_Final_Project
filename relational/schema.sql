-- openGauss baseline. Execute inside a new snapshot schema in one transaction.

CREATE TABLE "batch" (
  "batch_id" TEXT COLLATE "C" NOT NULL,
  "snapshot_id" TEXT COLLATE "C" NOT NULL,
  "schema_version" TEXT NOT NULL,
  "rule_version" TEXT NOT NULL,
  "started_at" TIMESTAMP WITH TIME ZONE NOT NULL,
  "status" TEXT NOT NULL,
  "finished_at" TIMESTAMP WITH TIME ZONE NOT NULL,
  PRIMARY KEY ("batch_id")
);

CREATE TABLE "movie" (
  "movie_id" TEXT COLLATE "C" NOT NULL,
  "canonical_title" TEXT NOT NULL,
  "first_seen_at" TIMESTAMP WITH TIME ZONE NOT NULL,
  "release_year" BIGINT,
  "release_date" DATE,
  "release_precision" TEXT,
  "series_id" TEXT COLLATE "C",
  "evidence_ref" TEXT NOT NULL,
  PRIMARY KEY ("movie_id"),
  CHECK (release_precision IS NULL OR release_precision IN ('year','month','day')),
  CHECK (release_date IS NULL OR (release_year IS NOT NULL AND release_precision IS NOT NULL
         AND release_year = EXTRACT(YEAR FROM release_date) AND release_precision IN ('month','day')))
);

CREATE TABLE "person" (
  "person_id" TEXT COLLATE "C" NOT NULL,
  "canonical_name" TEXT NOT NULL,
  PRIMARY KEY ("person_id")
);

CREATE TABLE "genre" (
  "genre_id" TEXT COLLATE "C" NOT NULL,
  "genre_name" TEXT NOT NULL,
  PRIMARY KEY ("genre_id")
);

CREATE TABLE "user" (
  "user_id" TEXT COLLATE "C" NOT NULL,
  "profile_name" TEXT,
  PRIMARY KEY ("user_id")
);

CREATE TABLE "version" (
  "version_id" TEXT COLLATE "C" NOT NULL,
  "movie_id" TEXT COLLATE "C" NOT NULL,
  "version_key" TEXT NOT NULL,
  "format" TEXT,
  "edition" TEXT,
  "region" TEXT,
  "language" TEXT,
  PRIMARY KEY ("version_id"),
  FOREIGN KEY ("movie_id") REFERENCES "movie" ("movie_id")
);

CREATE TABLE "source_item" (
  "source_item_id" TEXT COLLATE "C" NOT NULL,
  "source_system" TEXT NOT NULL,
  "source_key" TEXT NOT NULL,
  "source_url" TEXT,
  "fetched_at" TIMESTAMP WITH TIME ZONE,
  "classification" TEXT NOT NULL,
  "decision_reason" TEXT NOT NULL,
  "version_id" TEXT COLLATE "C",
  PRIMARY KEY ("source_item_id"),
  FOREIGN KEY ("version_id") REFERENCES "version" ("version_id"),
  CHECK (classification IN ('movie','non_movie','unknown')),
  CHECK ((classification = 'movie' AND version_id IS NOT NULL) OR (classification <> 'movie' AND version_id IS NULL))
);

CREATE TABLE "credit" (
  "movie_id" TEXT COLLATE "C" NOT NULL,
  "person_id" TEXT COLLATE "C" NOT NULL,
  "role" TEXT NOT NULL,
  "is_lead" BOOLEAN,
  PRIMARY KEY ("movie_id", "person_id", "role"),
  FOREIGN KEY ("movie_id") REFERENCES "movie" ("movie_id"),
  FOREIGN KEY ("person_id") REFERENCES "person" ("person_id"),
  CHECK (role IN ('actor','director')),
  CHECK (role = 'actor' OR is_lead IS NULL)
);

CREATE TABLE "movie_genre" (
  "movie_id" TEXT COLLATE "C" NOT NULL,
  "genre_id" TEXT COLLATE "C" NOT NULL,
  PRIMARY KEY ("movie_id", "genre_id"),
  FOREIGN KEY ("movie_id") REFERENCES "movie" ("movie_id"),
  FOREIGN KEY ("genre_id") REFERENCES "genre" ("genre_id")
);

CREATE TABLE "source_record" (
  "source_record_id" TEXT COLLATE "C" NOT NULL,
  "input_file_id" TEXT COLLATE "C" NOT NULL,
  "record_locator" TEXT NOT NULL,
  "raw_hash" TEXT NOT NULL,
  "source_item_id" TEXT COLLATE "C",
  "final_status" TEXT NOT NULL,
  "reason_code" TEXT NOT NULL,
  "source_encoding" TEXT NOT NULL,
  PRIMARY KEY ("source_record_id"),
  FOREIGN KEY ("source_item_id") REFERENCES "source_item" ("source_item_id"),
  CHECK (final_status IN ('retained','non_movie','unknown','invalid','duplicate'))
);

CREATE TABLE "review" (
  "review_id" TEXT COLLATE "C" NOT NULL,
  "source_record_id" TEXT COLLATE "C" NOT NULL,
  "source_item_id" TEXT COLLATE "C" NOT NULL,
  "user_id" TEXT COLLATE "C",
  "profile_name_raw" TEXT,
  "helpful_yes" BIGINT NOT NULL,
  "helpful_total" BIGINT NOT NULL,
  "score" DOUBLE PRECISION NOT NULL,
  "reviewed_at" TIMESTAMP WITH TIME ZONE NOT NULL,
  "summary" TEXT,
  "text" TEXT,
  PRIMARY KEY ("review_id"),
  UNIQUE ("source_record_id"),
  FOREIGN KEY ("source_record_id") REFERENCES "source_record" ("source_record_id"),
  FOREIGN KEY ("source_item_id") REFERENCES "source_item" ("source_item_id"),
  FOREIGN KEY ("user_id") REFERENCES "user" ("user_id"),
  CHECK (score >= 1 AND score <= 5),
  CHECK (helpful_yes >= 0 AND helpful_total >= helpful_yes)
);

CREATE TABLE "lineage_event" (
  "event_id" TEXT COLLATE "C" NOT NULL,
  "operation" TEXT NOT NULL,
  "batch_id" TEXT COLLATE "C" NOT NULL,
  "rule_version" TEXT NOT NULL,
  "reason" TEXT NOT NULL,
  "occurred_at" TIMESTAMP WITH TIME ZONE NOT NULL,
  PRIMARY KEY ("event_id"),
  FOREIGN KEY ("batch_id") REFERENCES "batch" ("batch_id")
);

CREATE TABLE "lineage_link" (
  "event_id" TEXT COLLATE "C" NOT NULL,
  "direction" TEXT NOT NULL,
  "entity_type" TEXT NOT NULL,
  "entity_id" TEXT COLLATE "C" NOT NULL,
  PRIMARY KEY ("event_id", "direction", "entity_type", "entity_id"),
  FOREIGN KEY ("event_id") REFERENCES "lineage_event" ("event_id"),
  CHECK (direction IN ('input','output')),
  CHECK (entity_type IN ('movie','version','source_item','source_record','review','person','genre','user','batch'))
);

CREATE TABLE warehouse_receipt (snapshot_id TEXT PRIMARY KEY, source_manifest_sha256 TEXT NOT NULL, receipt_json TEXT NOT NULL);
