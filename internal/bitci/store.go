package bitci

import (
	"strings"
)

func (controller *Controller) migrate() error {
	_, err := controller.db.Exec(`
		CREATE TABLE IF NOT EXISTS runners (name TEXT PRIMARY KEY, labels TEXT NOT NULL, slots INTEGER NOT NULL, free_bytes INTEGER NOT NULL, busy INTEGER NOT NULL, seen INTEGER NOT NULL);
		CREATE TABLE IF NOT EXISTS watches (branch TEXT PRIMARY KEY, sha TEXT NOT NULL, batch TEXT NOT NULL, reported INTEGER NOT NULL);
		CREATE TABLE IF NOT EXISTS jobs (
			id INTEGER PRIMARY KEY,
			batch TEXT NOT NULL,
			task TEXT NOT NULL,
			ref TEXT NOT NULL,
			submitted_ref TEXT,
			state TEXT NOT NULL,
			created_at TEXT NOT NULL,
			started_at TEXT,
			finished_at TEXT,
			exit_code INTEGER,
			log_path TEXT,
			tested_sha TEXT,
			config_json TEXT,
			checkout_root TEXT,
			config_relative TEXT,
			cleanup_pending INTEGER NOT NULL DEFAULT 0,
			attempt INTEGER NOT NULL DEFAULT 1,
			retry_of INTEGER,
			retry_root INTEGER,
			prior_exit_code INTEGER,
			queue_wait_seconds INTEGER NOT NULL DEFAULT 0,
			duration_seconds INTEGER NOT NULL DEFAULT 0,
			terminal_result TEXT,
			worker_pid INTEGER
		);
		CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(state, id);
		CREATE TABLE IF NOT EXISTS leases (
			resource TEXT NOT NULL,
			job_id INTEGER NOT NULL REFERENCES jobs(id),
			PRIMARY KEY (resource, job_id)
		);
		CREATE TABLE IF NOT EXISTS batch_refs (
			batch TEXT PRIMARY KEY,
			checkout_root TEXT NOT NULL,
			ref TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS staged_checkouts (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			pull_request INTEGER NOT NULL,
			source_ref TEXT NOT NULL DEFAULT '',
			sha TEXT NOT NULL,
			staged_at TEXT NOT NULL
		);
	`)
	if err != nil {
		return err
	}
	if err := controller.addStagedCheckoutColumn("source_ref", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if _, err := controller.db.Exec(`
		UPDATE staged_checkouts
		SET source_ref = CASE WHEN pull_request > 0
			THEN 'refs/pull/' || pull_request || '/head'
			ELSE 'refs/heads/main' END
		WHERE source_ref = ''
	`); err != nil {
		return err
	}
	if err := controller.addJobColumn("tested_sha", "TEXT"); err != nil {
		return err
	}
	if err := controller.addJobColumn("submitted_ref", "TEXT"); err != nil {
		return err
	}
	if err := controller.addJobColumn("config_json", "TEXT"); err != nil {
		return err
	}
	if err := controller.addJobColumn("checkout_root", "TEXT"); err != nil {
		return err
	}
	if err := controller.addJobColumn("config_relative", "TEXT"); err != nil {
		return err
	}
	for _, column := range []struct{ name, definition string }{
		{"cleanup_pending", "INTEGER NOT NULL DEFAULT 0"},
		{"attempt", "INTEGER NOT NULL DEFAULT 1"},
		{"retry_of", "INTEGER"},
		{"retry_root", "INTEGER"},
		{"prior_exit_code", "INTEGER"},
		{"queue_wait_seconds", "INTEGER NOT NULL DEFAULT 0"},
		{"duration_seconds", "INTEGER NOT NULL DEFAULT 0"},
		{"terminal_result", "TEXT"},
		{"worker_pid", "INTEGER"},
		{"runner", "TEXT NOT NULL DEFAULT ''"},
		{"lease_token", "TEXT NOT NULL DEFAULT ''"},
		{"lease_expires", "INTEGER NOT NULL DEFAULT 0"},
		{"log_received", "INTEGER NOT NULL DEFAULT 0"},
		{"lost_runs", "INTEGER NOT NULL DEFAULT 0"},
		{"shard", "INTEGER NOT NULL DEFAULT 0"},
		{"cancel_requested", "INTEGER NOT NULL DEFAULT 0"},
	} {
		if err := controller.addJobColumn(column.name, column.definition); err != nil {
			return err
		}
	}
	if err := controller.addBatchRefColumn("ref", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	_, err = controller.db.Exec("UPDATE batch_refs SET ref = (SELECT ref FROM jobs WHERE jobs.batch = batch_refs.batch LIMIT 1) WHERE ref = ''")
	return err
}

func (controller *Controller) addJobColumn(name, definition string) error {
	hasColumn, err := controller.hasJobColumn(name)
	if err != nil || hasColumn {
		return err
	}
	if _, alterErr := controller.db.Exec("ALTER TABLE jobs ADD COLUMN " + name + " " + definition); alterErr == nil {
		return nil
	} else {
		err = alterErr
	}
	hasColumn, checkErr := controller.hasJobColumn(name)
	if checkErr != nil {
		return checkErr
	}
	if hasColumn {
		return nil
	}
	return err
}

func (controller *Controller) hasJobColumn(name string) (bool, error) {
	if _, err := controller.db.Exec("SELECT " + name + " FROM jobs LIMIT 0"); err == nil {
		return true, nil
	} else if strings.Contains(err.Error(), "no such column: "+name) {
		return false, nil
	} else {
		return false, err
	}
}

func (controller *Controller) addBatchRefColumn(name, definition string) error {
	if _, err := controller.db.Exec("SELECT " + name + " FROM batch_refs LIMIT 0"); err == nil {
		return nil
	} else if !strings.Contains(err.Error(), "no such column: "+name) {
		return err
	}
	if _, err := controller.db.Exec("ALTER TABLE batch_refs ADD COLUMN " + name + " " + definition); err != nil {
		if _, checkErr := controller.db.Exec("SELECT " + name + " FROM batch_refs LIMIT 0"); checkErr != nil {
			return err
		}
	}
	return nil
}

func (controller *Controller) addStagedCheckoutColumn(name, definition string) error {
	if _, err := controller.db.Exec("SELECT " + name + " FROM staged_checkouts LIMIT 0"); err == nil {
		return nil
	} else if !strings.Contains(err.Error(), "no such column: "+name) {
		return err
	}
	if _, err := controller.db.Exec("ALTER TABLE staged_checkouts ADD COLUMN " + name + " " + definition); err != nil {
		if _, checkErr := controller.db.Exec("SELECT " + name + " FROM staged_checkouts LIMIT 0"); checkErr != nil {
			return err
		}
	}
	return nil
}
