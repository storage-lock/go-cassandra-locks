package cassandra_locks

// T4 回归测试：新增的 *WithStorageOptions 入口必须真正把底层 CassandraStorageOptions 透传到
// 构造过程（此前调用方只能靠包级 SetDefaultTimeProvider 换时间源，无法指定
// TableName）。

import (
	"context"
	"testing"
	"time"

	cassandra_storage "github.com/storage-lock/go-cassandra-storage"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestT4_StorageOptions_ExplicitWinsOverDefault 验证显式 storageOptions 的
// TimeProvider/TableName 覆盖包级默认值并到达构造函数。
func TestT4_StorageOptions_ExplicitWinsOverDefault(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	require.NoError(t, ShutdownAllFactories(ctx))
	t.Cleanup(func() { assert.NoError(t, ShutdownAllFactories(ctx)) })

	var gotOptions *cassandra_storage.CassandraStorageOptions
	old := newCassandraStorage
	newCassandraStorage = func(ctx context.Context, options *cassandra_storage.CassandraStorageOptions) (storage.Storage, error) {
		gotOptions = options
		return newT4MemStorage(&t4FixedProvider{value: time.Unix(1790000000, 0)}), nil
	}
	t.Cleanup(func() { newCassandraStorage = old })

	explicit := &t4FixedProvider{value: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	factory, err := GetCassandraLockFactoryBySessionWithStorageOptions(ctx, T4Client, "t4-keyspace",
		cassandra_storage.NewCassandraStorageOptions().
			SetTableName("t4-explicit-table").
			SetTimeProvider(explicit))
	require.NoError(t, err)
	require.NotNil(t, factory)
	require.NotNil(t, gotOptions)
	assert.Equal(t, explicit, gotOptions.TimeProvider, "显式 TimeProvider 必须覆盖包级默认")
	assert.Equal(t, "t4-explicit-table", gotOptions.TableName, "TableName 必须透传")
}

// TestT4_StorageOptions_NilOptionsFallsBack 验证 storageOptions 为 nil 时等价于旧入口。
func TestT4_StorageOptions_NilOptionsFallsBack(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, ShutdownAllFactories(ctx))
	t.Cleanup(func() { assert.NoError(t, ShutdownAllFactories(ctx)) })

	var gotOptions *cassandra_storage.CassandraStorageOptions
	old := newCassandraStorage
	newCassandraStorage = func(ctx context.Context, options *cassandra_storage.CassandraStorageOptions) (storage.Storage, error) {
		gotOptions = options
		return newT4MemStorage(&t4FixedProvider{value: time.Unix(1790000000, 0)}), nil
	}
	t.Cleanup(func() { newCassandraStorage = old })

	factory, err := GetCassandraLockFactoryBySessionWithStorageOptions(ctx, T4Client, "t4-keyspace", nil)
	require.NoError(t, err)
	require.NotNil(t, factory)
	require.NotNil(t, gotOptions)
	assert.Equal(t, currentTimeProvider(), gotOptions.TimeProvider, "nil 时沿用包级默认时间源")
}

// TestT4_StorageOptions_NilInputsRejected 验证新增入口对 nil 句柄返回错误（旧实现在初始化阶段 panic）。
func TestT4_StorageOptions_NilInputsRejected(t *testing.T) {
	ctx := context.Background()
	_, err := GetCassandraLockFactoryBySessionWithStorageOptions(ctx, nil, "t4-keyspace", cassandra_storage.NewCassandraStorageOptions())
	assert.Error(t, err)

	_, err = NewCassandraLockBySessionWithStorageOptions(ctx, nil, "t4-keyspace", "lock", cassandra_storage.NewCassandraStorageOptions(), nil)
	assert.Error(t, err)
}

// TestT4_StorageOptions_LockUsesExplicitTime 端到端：锁的时间来自显式 options 的 TimeProvider。
func TestT4_StorageOptions_LockUsesExplicitTime(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, ShutdownAllFactories(ctx))
	t.Cleanup(func() { assert.NoError(t, ShutdownAllFactories(ctx)) })

	explicit := &t4FixedProvider{value: time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)}
	old := newCassandraStorage
	newCassandraStorage = func(ctx context.Context, options *cassandra_storage.CassandraStorageOptions) (storage.Storage, error) {
		return newT4MemStorage(options.TimeProvider), nil
	}
	t.Cleanup(func() { newCassandraStorage = old })

	factory, err := GetCassandraLockFactoryBySessionWithStorageOptions(ctx, T4Client, "t4-keyspace",
		cassandra_storage.NewCassandraStorageOptions().SetTimeProvider(explicit))
	require.NoError(t, err)

	cl, err := factory.CreateLockWithOptions(storage_lock.NewStorageLockOptionsWithLockId("t4-explicit-time-lock"))
	require.NoError(t, err)
	require.NoError(t, cl.Lock(ctx, "t4-owner"))
	defer func() { assert.NoError(t, cl.UnLock(ctx, "t4-owner")) }()

	info, err := factory.Storage.Get(ctx, "t4-explicit-time-lock")
	require.NoError(t, err)
	parsed, err := storage.LockInformationFromJsonString(info)
	require.NoError(t, err)
	assert.Equal(t, explicit.value, parsed.LockBeginTime.UTC(), "锁的开始时间必须来自显式注入的时间源")
}
