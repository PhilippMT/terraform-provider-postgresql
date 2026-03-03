package postgresql

import (
	"testing"

	"github.com/blang/semver"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

func TestValidatePrivilegesMaintainRequires17(t *testing.T) {
	d := schema.TestResourceDataRaw(t, resourcePostgreSQLGrant().Schema, map[string]any{
		"role":        "test",
		"database":    "postgres",
		"schema":      "public",
		"object_type": "table",
		"privileges":  []any{"MAINTAIN"},
	})

	db := &DBConnection{version: semver.MustParse("16.0.0")}
	if err := validatePrivileges(db, d); err == nil {
		t.Fatalf("expected MAINTAIN to be rejected for version %s", db.version)
	}

	db.version = semver.MustParse("17.0.0")
	if err := validatePrivileges(db, d); err != nil {
		t.Fatalf("expected MAINTAIN to be allowed for version %s: %v", db.version, err)
	}
}

func TestValidatePrivilegesLargeObjectRequires18(t *testing.T) {
	d := schema.TestResourceDataRaw(t, resourcePostgreSQLDefaultPrivileges().Schema, map[string]any{
		"role":        "test",
		"database":    "postgres",
		"owner":       "owner",
		"object_type": "large_object",
		"privileges":  []any{"SELECT"},
	})

	db := &DBConnection{version: semver.MustParse("17.0.0")}
	if err := validatePrivileges(db, d); err == nil {
		t.Fatalf("expected large_object default privileges to be rejected for version %s", db.version)
	}

	db.version = semver.MustParse("18.0.0")
	if err := validatePrivileges(db, d); err != nil {
		t.Fatalf("expected large_object default privileges to be allowed for version %s: %v", db.version, err)
	}
}
