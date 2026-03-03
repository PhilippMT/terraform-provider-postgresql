package postgresql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsConfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/rdsdata"
	"github.com/aws/aws-sdk-go-v2/service/rdsdata/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

const rdsDataDriverName = "aws-rds-data"

type dataAPIDriver struct{}

type dataAPIDriverConfig struct {
	ResourceArn string
	SecretArn   string
	Database    string
	Schema      string
	Region      string
	Profile     string
	RoleArn     string
	Endpoint    string
}

type dataAPIConn struct {
	client   *rdsdata.Client
	cfg      dataAPIDriverConfig
	mu       sync.Mutex
	activeTx string
}

type dataAPIStmt struct {
	conn  *dataAPIConn
	query string
}

type dataAPIRows struct {
	columns []string
	records [][]types.Field
	pos     int
}

func (d dataAPIDriver) Open(name string) (driver.Conn, error) {
	return openDataAPIConn(context.Background(), name)
}

func init() {
	sql.Register(rdsDataDriverName, dataAPIDriver{})
}

func openDataAPIConn(ctx context.Context, name string) (driver.Conn, error) {
	cfg, err := parseDataAPIDSN(name)
	if err != nil {
		return nil, err
	}

	loadOpts := []func(*awsConfig.LoadOptions) error{}
	if cfg.Region != "" {
		loadOpts = append(loadOpts, awsConfig.WithRegion(cfg.Region))
	}
	if cfg.Profile != "" {
		loadOpts = append(loadOpts, awsConfig.WithSharedConfigProfile(cfg.Profile))
	}
	if cfg.Endpoint != "" {
		endpoint := cfg.Endpoint
		loadOpts = append(loadOpts, awsConfig.WithBaseEndpoint(endpoint))
	}

	awsCfg, err := awsConfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("loading AWS config for RDS Data API: %w", err)
	}

	if cfg.RoleArn != "" {
		stsClient := sts.NewFromConfig(awsCfg)
		roleOutput, err := stsClient.AssumeRole(ctx, &sts.AssumeRoleInput{
			RoleArn:         aws.String(cfg.RoleArn),
			RoleSessionName: aws.String("TerraformPostgresqlProviderRDSData"),
		})
		if err != nil {
			return nil, fmt.Errorf("assume role for RDS Data API: %w", err)
		}

		assumeOpts := []func(*awsConfig.LoadOptions) error{
			awsConfig.WithCredentialsProvider(
				aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(
					aws.ToString(roleOutput.Credentials.AccessKeyId),
					aws.ToString(roleOutput.Credentials.SecretAccessKey),
					aws.ToString(roleOutput.Credentials.SessionToken),
				)),
			),
			awsConfig.WithRegion(awsCfg.Region),
		}
		if cfg.Endpoint != "" {
			assumeOpts = append(assumeOpts, awsConfig.WithBaseEndpoint(cfg.Endpoint))
		}

		awsCfg, err = awsConfig.LoadDefaultConfig(ctx, assumeOpts...)
		if err != nil {
			return nil, fmt.Errorf("reload AWS config with assumed role for RDS Data API: %w", err)
		}
	}

	client := rdsdata.NewFromConfig(awsCfg)

	return &dataAPIConn{
		client: client,
		cfg:    *cfg,
	}, nil
}

func parseDataAPIDSN(dsn string) (*dataAPIDriverConfig, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid RDS Data API DSN: %w", err)
	}

	if u.Scheme != "rdsdata" && u.Scheme != "awsrdsdata" {
		return nil, fmt.Errorf("unsupported RDS Data API DSN scheme %q", u.Scheme)
	}

	cfg := &dataAPIDriverConfig{}
	if db := strings.TrimPrefix(u.Path, "/"); db != "" {
		cfg.Database = db
	}

	values := u.Query()
	cfg.ResourceArn = values.Get("resource_arn")
	cfg.SecretArn = values.Get("secret_arn")
	cfg.Schema = values.Get("schema")
	cfg.Region = values.Get("region")
	cfg.Profile = values.Get("profile")
	cfg.RoleArn = values.Get("role_arn")
	cfg.Endpoint = values.Get("endpoint")

	if cfg.ResourceArn == "" || cfg.SecretArn == "" {
		return nil, errors.New("resource_arn and secret_arn are required for RDS Data API connections")
	}

	return cfg, nil
}

func (c *dataAPIConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *dataAPIConn) Close() error {
	return nil
}

func (c *dataAPIConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *dataAPIConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.activeTx != "" {
		return nil, errors.New("transaction already in progress")
	}

	out, err := c.client.BeginTransaction(ctx, &rdsdata.BeginTransactionInput{
		Database:    aws.String(c.cfg.Database),
		ResourceArn: aws.String(c.cfg.ResourceArn),
		SecretArn:   aws.String(c.cfg.SecretArn),
		Schema:      aws.String(c.cfg.Schema),
	})
	if err != nil {
		return nil, fmt.Errorf("begin transaction via RDS Data API: %w", err)
	}

	c.activeTx = aws.ToString(out.TransactionId)
	return &dataAPITx{conn: c, id: c.activeTx}, nil
}

func (c *dataAPIConn) currentTx() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeTx
}

func (c *dataAPIConn) clearTx(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeTx == id {
		c.activeTx = ""
	}
}

func (c *dataAPIConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	return &dataAPIStmt{conn: c, query: query}, nil
}

func (c *dataAPIConn) Exec(query string, args []driver.Value) (driver.Result, error) {
	return c.ExecContext(context.Background(), query, namedValuesFromValues(args))
}

func (c *dataAPIConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	out, err := c.execute(ctx, query, args, false)
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(out.NumberOfRecordsUpdated), nil
}

func (c *dataAPIConn) Query(query string, args []driver.Value) (driver.Rows, error) {
	return c.QueryContext(context.Background(), query, namedValuesFromValues(args))
}

func (c *dataAPIConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	out, err := c.execute(ctx, query, args, true)
	if err != nil {
		return nil, err
	}

	columns := make([]string, 0, len(out.ColumnMetadata))
	for _, col := range out.ColumnMetadata {
		columns = append(columns, aws.ToString(col.Name))
	}

	return &dataAPIRows{
		columns: columns,
		records: out.Records,
	}, nil
}

func (c *dataAPIConn) Ping(ctx context.Context) error {
	_, err := c.execute(ctx, "SELECT 1", nil, false)
	return err
}

func (c *dataAPIConn) CheckNamedValue(nv *driver.NamedValue) error {
	switch nv.Value.(type) {
	case nil, int64, float64, bool, string, []byte, time.Time, int, int32:
		return nil
	default:
		return driver.ErrSkip
	}
}

func (c *dataAPIConn) execute(ctx context.Context, query string, args []driver.NamedValue, includeResults bool) (*rdsdata.ExecuteStatementOutput, error) {
	sqlText, params, err := buildSQLAndParams(query, args)
	if err != nil {
		return nil, err
	}

	input := &rdsdata.ExecuteStatementInput{
		Database:              aws.String(c.cfg.Database),
		ResourceArn:           aws.String(c.cfg.ResourceArn),
		SecretArn:             aws.String(c.cfg.SecretArn),
		Sql:                   aws.String(sqlText),
		Parameters:            params,
		IncludeResultMetadata: includeResults,
	}

	if c.cfg.Schema != "" {
		input.Schema = aws.String(c.cfg.Schema)
	}

	if tx := c.currentTx(); tx != "" {
		input.TransactionId = aws.String(tx)
	}

	out, err := c.client.ExecuteStatement(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("execute via RDS Data API: %w", err)
	}
	return out, nil
}

func (s *dataAPIStmt) Close() error {
	return nil
}

func (s *dataAPIStmt) NumInput() int {
	return -1
}

func (s *dataAPIStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), namedValuesFromValues(args))
}

func (s *dataAPIStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *dataAPIStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), namedValuesFromValues(args))
}

func (s *dataAPIStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

func (r *dataAPIRows) Columns() []string {
	return r.columns
}

func (r *dataAPIRows) Close() error {
	return nil
}

func (r *dataAPIRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.records) {
		return io.EOF
	}

	fields := r.records[r.pos]
	if len(dest) < len(fields) {
		return fmt.Errorf("destination has %d slots but record has %d columns", len(dest), len(fields))
	}

	for i, field := range fields {
		val, err := convertField(field)
		if err != nil {
			return err
		}
		dest[i] = val
	}

	r.pos++
	return nil
}

type dataAPITx struct {
	conn *dataAPIConn
	id   string
}

func (t *dataAPITx) Commit() error {
	_, err := t.conn.client.CommitTransaction(context.Background(), &rdsdata.CommitTransactionInput{
		ResourceArn:   aws.String(t.conn.cfg.ResourceArn),
		SecretArn:     aws.String(t.conn.cfg.SecretArn),
		TransactionId: aws.String(t.id),
	})
	if err == nil {
		t.conn.clearTx(t.id)
	}
	return err
}

func (t *dataAPITx) Rollback() error {
	_, err := t.conn.client.RollbackTransaction(context.Background(), &rdsdata.RollbackTransactionInput{
		ResourceArn:   aws.String(t.conn.cfg.ResourceArn),
		SecretArn:     aws.String(t.conn.cfg.SecretArn),
		TransactionId: aws.String(t.id),
	})
	if err == nil {
		t.conn.clearTx(t.id)
	}
	return err
}

func buildSQLAndParams(query string, args []driver.NamedValue) (string, []types.SqlParameter, error) {
	params := make([]types.SqlParameter, 0, len(args))
	nameByOrdinal := map[int]string{}

	for _, arg := range args {
		if arg.Ordinal == 0 {
			arg.Ordinal = len(nameByOrdinal) + 1
		}
		name := arg.Name
		if name == "" {
			name = fmt.Sprintf("p%d", arg.Ordinal)
		}
		nameByOrdinal[arg.Ordinal] = name

		field, err := toSQLField(arg.Value)
		if err != nil {
			return "", nil, err
		}
		params = append(params, types.SqlParameter{
			Name:  aws.String(name),
			Value: field,
		})
	}

	re := regexp.MustCompile(`\$\d+`)
	sqlText := re.ReplaceAllStringFunc(query, func(in string) string {
		idx, _ := strconv.Atoi(strings.TrimPrefix(in, "$"))
		name := nameByOrdinal[idx]
		if name == "" {
			name = fmt.Sprintf("p%d", idx)
		}
		return ":" + name
	})

	return sqlText, params, nil
}

func toSQLField(value any) (types.Field, error) {
	switch v := value.(type) {
	case nil:
		return &types.FieldMemberIsNull{Value: true}, nil
	case bool:
		return &types.FieldMemberBooleanValue{Value: v}, nil
	case int:
		return &types.FieldMemberLongValue{Value: int64(v)}, nil
	case int32:
		return &types.FieldMemberLongValue{Value: int64(v)}, nil
	case int64:
		return &types.FieldMemberLongValue{Value: v}, nil
	case float32:
		return &types.FieldMemberDoubleValue{Value: float64(v)}, nil
	case float64:
		return &types.FieldMemberDoubleValue{Value: v}, nil
	case string:
		return &types.FieldMemberStringValue{Value: v}, nil
	case []byte:
		return &types.FieldMemberBlobValue{Value: v}, nil
	case time.Time:
		return &types.FieldMemberStringValue{Value: v.Format(time.RFC3339Nano)}, nil
	default:
		return nil, fmt.Errorf("unsupported parameter type %T for RDS Data API", v)
	}
}

func convertField(field types.Field) (driver.Value, error) {
	switch v := field.(type) {
	case *types.FieldMemberIsNull:
		return nil, nil
	case *types.FieldMemberStringValue:
		return v.Value, nil
	case *types.FieldMemberBooleanValue:
		return v.Value, nil
	case *types.FieldMemberLongValue:
		return v.Value, nil
	case *types.FieldMemberDoubleValue:
		return v.Value, nil
	case *types.FieldMemberBlobValue:
		return v.Value, nil
	case *types.FieldMemberArrayValue:
		return renderArrayValue(v.Value), nil
	default:
		return nil, fmt.Errorf("unsupported field type %T from RDS Data API", field)
	}
}

func renderArrayValue(v types.ArrayValue) []byte {
	switch val := v.(type) {
	case *types.ArrayValueMemberStringValues:
		return encodeArrayStrings(val.Value)
	case *types.ArrayValueMemberBooleanValues:
		items := make([]string, len(val.Value))
		for i, b := range val.Value {
			items[i] = strconv.FormatBool(b)
		}
		return encodeArrayStrings(items)
	case *types.ArrayValueMemberDoubleValues:
		items := make([]string, len(val.Value))
		for i, f := range val.Value {
			items[i] = strconv.FormatFloat(f, 'f', -1, 64)
		}
		return encodeArrayStrings(items)
	case *types.ArrayValueMemberLongValues:
		items := make([]string, len(val.Value))
		for i, n := range val.Value {
			items[i] = strconv.FormatInt(n, 10)
		}
		return encodeArrayStrings(items)
	case *types.ArrayValueMemberArrayValues:
		items := make([]string, len(val.Value))
		for i, nested := range val.Value {
			items[i] = string(renderArrayValue(nested))
		}
		return encodeArrayStrings(items)
	default:
		return nil
	}
}

func encodeArrayStrings(items []string) []byte {
	escaped := make([]string, len(items))
	for i, item := range items {
		escaped[i] = `"` + escapeArrayElement(item) + `"`
	}
	return []byte("{" + strings.Join(escaped, ",") + "}")
}

func escapeArrayElement(val string) string {
	val = strings.ReplaceAll(val, `\`, `\\`)
	val = strings.ReplaceAll(val, `"`, `\"`)
	return val
}

func namedValuesFromValues(values []driver.Value) []driver.NamedValue {
	named := make([]driver.NamedValue, len(values))
	for i, v := range values {
		named[i] = driver.NamedValue{
			Ordinal: i + 1,
			Value:   v,
		}
	}
	return named
}
