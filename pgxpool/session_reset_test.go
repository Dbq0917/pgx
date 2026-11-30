package pgxpool_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func acquireTestConns(t *testing.T, ctx context.Context, db *pgxpool.Pool, n int) []*pgxpool.Conn {
	t.Helper()

	conns := make([]*pgxpool.Conn, 0, n)
	for range n {
		conn, err := db.Acquire(ctx)
		require.NoError(t, err)
		conns = append(conns, conn)
	}
	return conns
}

func releaseTestConns(conns []*pgxpool.Conn) {
	for _, conn := range conns {
		conn.Release()
	}
}

func waitForIdleConns(t *testing.T, db *pgxpool.Pool, n int32) {
	t.Helper()

	require.Eventually(t, func() bool {
		return db.Stat().IdleConns() == n
	}, 5*time.Second, time.Millisecond)
}

func TestPoolResetsSessionStateBetweenBorrows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	config.MaxConns = 20
	config.HealthCheckPeriod = time.Hour
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "set time zone 'UTC'")
		return err
	}

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	const connCount = 20
	firstBorrow := acquireTestConns(t, ctx, db, connCount)

	var baselineSearchPath string
	for i, conn := range firstBorrow {
		if i == 0 {
			err := conn.QueryRow(ctx, "show search_path", pgx.QueryExecModeSimpleProtocol).Scan(&baselineSearchPath)
			require.NoError(t, err)
		}

		_, err := conn.Exec(ctx, "set time zone 'America/Chicago'")
		require.NoError(t, err)

		_, err = conn.Exec(ctx, "set search_path to leaked_schema, public")
		require.NoError(t, err)

		var n int64
		err = conn.QueryRow(ctx, "select $1::int8", int64(i)).Scan(&n)
		require.NoError(t, err)
		require.EqualValues(t, i, n)
	}

	releaseTestConns(firstBorrow)
	waitForIdleConns(t, db, connCount)

	secondBorrow := db.AcquireAllIdle(ctx)
	require.Len(t, secondBorrow, connCount)

	for i, conn := range secondBorrow {
		var timeZone, searchPath string
		err := conn.QueryRow(ctx, "show timezone", pgx.QueryExecModeSimpleProtocol).Scan(&timeZone)
		require.NoError(t, err)
		require.Equal(t, "UTC", timeZone)

		err = conn.QueryRow(ctx, "show search_path", pgx.QueryExecModeSimpleProtocol).Scan(&searchPath)
		require.NoError(t, err)
		require.Equal(t, baselineSearchPath, searchPath)

		var preparedStatements int64
		var preparedStatementNames string
		err = conn.QueryRow(ctx, "select count(*), coalesce(string_agg(name, ','), '') from pg_prepared_statements", pgx.QueryExecModeSimpleProtocol).Scan(&preparedStatements, &preparedStatementNames)
		require.NoError(t, err)
		require.EqualValues(t, 1, preparedStatements, "session reset must not invalidate the statement cache: %s", preparedStatementNames)

		var n int64
		err = conn.QueryRow(ctx, "select $1::int8", int64(i)).Scan(&n)
		require.NoError(t, err)
		require.EqualValues(t, i, n)
	}

	releaseTestConns(secondBorrow)
	waitForIdleConns(t, db, connCount)
}

func TestPoolResetsStatementCacheAfterDeallocateAll(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	config.MaxConns = 20
	config.HealthCheckPeriod = time.Hour

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	const connCount = 20
	firstBorrow := acquireTestConns(t, ctx, db, connCount)

	for i, conn := range firstBorrow {
		var n int64
		err := conn.QueryRow(ctx, "select $1::int8", int64(i)).Scan(&n)
		require.NoError(t, err)
		require.EqualValues(t, i, n)

		_, err = conn.Exec(ctx, "deallocate all")
		require.NoError(t, err)

		err = conn.QueryRow(ctx, "select $1::int8", int64(i)).Scan(&n)
		require.NoError(t, err)
		require.EqualValues(t, i, n)
	}

	releaseTestConns(firstBorrow)
	waitForIdleConns(t, db, connCount)

	secondBorrow := db.AcquireAllIdle(ctx)
	require.Len(t, secondBorrow, connCount)

	for i, conn := range secondBorrow {
		var preparedStatements int64
		err := conn.QueryRow(ctx, "select count(*) from pg_prepared_statements", pgx.QueryExecModeSimpleProtocol).Scan(&preparedStatements)
		require.NoError(t, err)
		require.Zero(t, preparedStatements)

		var n int64
		err = conn.QueryRow(ctx, "select $1::int8", int64(i)).Scan(&n)
		require.NoError(t, err)
		require.EqualValues(t, i, n)
	}

	releaseTestConns(secondBorrow)
	waitForIdleConns(t, db, connCount)
}
