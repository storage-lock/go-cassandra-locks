package cassandra_locks

import (
	"context"
	"fmt"

	"github.com/gocql/gocql"
	cassandra_storage "github.com/storage-lock/go-cassandra-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
)

// 本文件补齐 T4 审查发现的透传缺口：cassandra-locks 之前只能靠包级
// SetDefaultTimeProvider 换时间源，无法按工厂实例指定 TableName 或显式覆盖
// TimeProvider。
//
// 注意：工厂按 session 指针单例缓存，第一次初始化后 storageOptions 不再生效；
// 想换参数请先 ShutdownAllFactories 再重建。

// GetCassandraLockFactoryBySessionWithStorageOptions 与 GetCassandraLockFactoryBySession 相同，
// 可额外指定底层 CassandraStorageOptions。storageOptions 为 nil 时等价于旧入口。
//
// storageOptions 的 ConnectionManager 会被强制替换为「复用入参 session」的连接管理器，
// Keyspace 为空时填 keyspace；其余字段（TableName / TimeProvider）按调用方传入的值生效。
func GetCassandraLockFactoryBySessionWithStorageOptions(ctx context.Context, session *gocql.Session, keyspace string, storageOptions *cassandra_storage.CassandraStorageOptions) (*storage_lock_factory.StorageLockFactory[*gocql.Session], error) {
	if storageOptions == nil {
		return GetCassandraLockFactoryBySession(ctx, session, keyspace)
	}
	if session == nil {
		return nil, fmt.Errorf("session can not nil")
	}
	return cassandraClientBeanFactory.GetOrInit(ctx, session, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*gocql.Session], error) {
		cm := cassandra_storage.NewCassandraConnectionManagerFromSession(session)
		storageOptions.SetConnectionManager(cm)
		if storageOptions.Keyspace == "" {
			storageOptions.SetKeyspace(keyspace)
		}
		storage, err := newCassandraStorage(ctx, storageOptions)
		if err != nil {
			return nil, err
		}
		return storage_lock_factory.NewStorageLockFactory[*gocql.Session](storage, nil), nil
	})
}

// NewCassandraLockBySessionWithStorageOptions 从已有 Session + 底层 Storage 选项 + 锁选项创建锁。
func NewCassandraLockBySessionWithStorageOptions(ctx context.Context, session *gocql.Session, keyspace string, lockId string, storageOptions *cassandra_storage.CassandraStorageOptions, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetCassandraLockFactoryBySessionWithStorageOptions(ctx, session, keyspace, storageOptions)
	if err != nil {
		return nil, err
	}
	if options == nil {
		return factory.CreateLock(lockId)
	}
	if options.LockId == "" {
		options.LockId = lockId
	}
	return factory.CreateLockWithOptions(options)
}
