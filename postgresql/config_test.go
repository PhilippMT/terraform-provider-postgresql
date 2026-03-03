package postgresql

import (
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/blang/semver"
	"net/url"
)

func TestConfigConnParams(t *testing.T) {
	var tests = []struct {
		input *Config
		want  []string
	}{
		{&Config{Scheme: "postgres", SSLMode: "require", ConnectTimeoutSec: 10}, []string{"connect_timeout=10", "sslmode=require"}},
		{&Config{Scheme: "postgres", SSLMode: "disable"}, []string{"connect_timeout=0", "sslmode=disable"}},
		{&Config{Scheme: "awspostgres", ConnectTimeoutSec: 10}, []string{}},
		{&Config{Scheme: "awspostgres", SSLMode: "disable"}, []string{}},
		{&Config{ExpectedVersion: semver.MustParse("9.0.0"), ApplicationName: "Terraform provider"}, []string{"fallback_application_name=Terraform+provider"}},
		{&Config{ExpectedVersion: semver.MustParse("8.0.0"), ApplicationName: "Terraform provider"}, []string{}},
		{&Config{SSLClientCert: &ClientCertificateConfig{CertificatePath: "/path/to/public-certificate.pem", KeyPath: "/path/to/private-key.pem"}}, []string{"sslcert=%2Fpath%2Fto%2Fpublic-certificate.pem", "sslkey=%2Fpath%2Fto%2Fprivate-key.pem"}},
		{&Config{SSLRootCertPath: "/path/to/root.pem"}, []string{"sslrootcert=%2Fpath%2Fto%2Froot.pem"}},
	}

	for _, test := range tests {

		connParams := test.input.connParams()

		sort.Strings(connParams)
		sort.Strings(test.want)

		if !reflect.DeepEqual(connParams, test.want) {
			t.Errorf("Config.connParams(%+v) returned %#v, want %#v", test.input, connParams, test.want)
		}

	}
}

func TestConfigConnStr(t *testing.T) {
	var tests = []struct {
		input        *Config
		wantDbURL    string
		wantDbParams []string
	}{
		{&Config{Scheme: "postgres", Host: "localhost", Port: 5432, Username: "postgres_user", Password: "postgres_password", SSLMode: "disable"}, "postgres://postgres_user:postgres_password@localhost:5432/postgres", []string{"connect_timeout=0", "sslmode=disable"}},
		{&Config{Scheme: "postgres", Host: "localhost", Port: 5432, Username: "spaced user", Password: "spaced password", SSLMode: "disable"}, "postgres://spaced%20user:spaced%20password@localhost:5432/postgres", []string{"connect_timeout=0", "sslmode=disable"}},
	}

	for _, test := range tests {

		connStr := test.input.connStr("postgres")

		splitConnStr := strings.Split(connStr, "?")

		if splitConnStr[0] != test.wantDbURL {
			t.Errorf("Config.connStr(%+v) returned %#v, want %#v", test.input, splitConnStr[0], test.wantDbURL)
		}

		connParams := strings.Split(splitConnStr[1], "&")

		sort.Strings(connParams)
		sort.Strings(test.wantDbParams)

		if !reflect.DeepEqual(connParams, test.wantDbParams) {
			t.Errorf("Config.connStr(%+v) returned %#v, want %#v", test.input, connParams, test.wantDbParams)
		}

	}
}

func TestConfigDataAPIDSN(t *testing.T) {
	cfg := &Config{
		AWSDataAPIResourceArn: "arn:aws:rds:us-east-1:123456789012:cluster:test",
		AWSDataAPISecretArn:   "arn:aws:secretsmanager:us-east-1:123456789012:secret:test",
		AWSDataAPIRegion:      "us-east-1",
		AWSDataAPISchema:      "public",
		AWSDataAPIProfile:     "dev",
		AWSDataAPIEndpoint:    "https://example.com",
		AWSDataAPIRoleArn:     "arn:aws:iam::123456789012:role/test",
	}

	dsn, err := cfg.dataAPIDSN("postgres")
	if err != nil {
		t.Fatalf("dataAPIDSN returned error: %v", err)
	}

	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("failed to parse DSN: %v", err)
	}

	if parsed.Scheme != "rdsdata" {
		t.Fatalf("unexpected scheme %s", parsed.Scheme)
	}

	values := parsed.Query()
	checks := map[string]string{
		"resource_arn": cfg.AWSDataAPIResourceArn,
		"secret_arn":   cfg.AWSDataAPISecretArn,
		"region":       cfg.AWSDataAPIRegion,
		"schema":       cfg.AWSDataAPISchema,
		"profile":      cfg.AWSDataAPIProfile,
		"endpoint":     cfg.AWSDataAPIEndpoint,
		"role_arn":     cfg.AWSDataAPIRoleArn,
	}

	for key, expected := range checks {
		if got := values.Get(key); got != expected {
			t.Fatalf("query param %s = %s, want %s", key, got, expected)
		}
	}
}
