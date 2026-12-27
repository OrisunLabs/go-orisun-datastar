package main

import (
	"testing"

	"github.com/OrisunLabs/go-orisun-datastar/internal/sqlitetest"
)

// A rebuild must forget which occurrences were applied, or replay would skip
// them all. Erased accounts keep their evidence next to their marker.
func TestResetReadModelsClearsEvidenceExceptForErasedAccounts(t *testing.T) {
	pool := sqlitetest.New(t)
	if _, err := pool.ExecContext(t.Context(), `
		INSERT INTO auth_user(id,user_registered_id,name,email) VALUES('user','user','Name','user@example.com');
		INSERT INTO auth_erased_users(user_id) VALUES('erased');
		INSERT INTO auth_event_positions VALUES('user',1,1,'UserRegistered'),('erased',2,2,'UserRegistered');
		INSERT INTO profile_stats(user_id,last_event_commit_position,last_event_prepare_position) VALUES('user',1,1);
		INSERT INTO profile_event_positions VALUES('user',1,1,'UserRegistered');
		INSERT INTO todo_items(todo_id,user_id,title,last_event_commit_position,last_event_prepare_position,created_at,updated_at) VALUES('todo','user','Title',3,3,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP);
		INSERT INTO todo_event_positions VALUES('todo',3,3,'TodoCreated');
		INSERT INTO announcement_items VALUES('notice','T','B',NULL,'user',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,NULL,4,4);
		INSERT INTO announcement_event_positions VALUES('notice',4,4,'AnnouncementDefined');
		INSERT INTO announcement_change_items(change_id,kind,title,body,proposed_by,proposed_at,last_event_commit_position,last_event_prepare_position) VALUES('change','define','T','B','user',CURRENT_TIMESTAMP,3,4);
		INSERT INTO announcement_change_event_positions VALUES('change',3,4,'AnnouncementChangeProposed')`); err != nil {
		t.Fatal(err)
	}
	if err := resetReadModels(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	var left string
	if err := pool.QueryRowContext(t.Context(), `SELECT group_concat(row_key, ',') FROM (
		SELECT row_key FROM auth_event_positions UNION ALL
		SELECT row_key FROM profile_event_positions UNION ALL
		SELECT row_key FROM announcement_event_positions UNION ALL
		SELECT row_key FROM announcement_change_event_positions UNION ALL
		SELECT row_key FROM todo_event_positions)`).Scan(&left); err != nil || left != "erased" {
		t.Fatalf("evidence left for %q, error = %v, want only the erased account", left, err)
	}
}
