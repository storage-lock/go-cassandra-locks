package cassandra_locks

import (
	"context"
	"errors"
	"sync"

	"github.com/gocql/gocql"

	cassandra_storage "github.com/storage-lock/go-cassandra-storage"
	"github.com/storage-lock/go-storage"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
)

// 对象存储/NoSQL 存储没有可靠的服务端时钟，必须显式注入时间源才能满足
// go-storage 的 CapabilityReliableTime；本包默认注入本机时间（cassandra_storage.LocalTimeProvider）。
//
// 本机时间只适合单机或节点间已完成时钟同步（如统一 NTP）的部署。跨机房、跨云、
// VM 时钟漂移明显时，应在首次创建工厂之前调用 SetDefaultTimeProvider 换成
// 外部时间源（如 github.com/storage-lock/go-ntp-time-provider），否则过期时间
// 判断会失真：时钟快的节点会过早抢占别人的锁，时钟慢的节点会长时间占用已成
// 墓碑的锁。
//
// 注意工厂是按 client/bucket/keyspace 单例缓存的，SetDefaultTimeProvider 只影响
// 之后新创建的工厂；已经创建过的工厂要先用 ShutdownAllFactories 关掉。
var (
	defaultTimeProviderMu sync.RWMutex
	defaultTimeProvider   storage.TimeProvider = &cassandra_storage.LocalTimeProvider{}
)

// currentTimeProvider 返回当前生效的默认时间源，并发安全。
func currentTimeProvider() storage.TimeProvider {
	defaultTimeProviderMu.RLock()
	defer defaultTimeProviderMu.RUnlock()
	return defaultTimeProvider
}

// SetDefaultTimeProvider 替换本包创建工厂时注入的默认时间源。
// 传 nil 表示恢复默认的本机时间。已经创建过的工厂不会自动切换时间源，
// 需要先 ShutdownAllFactories 再重新创建。
func SetDefaultTimeProvider(provider storage.TimeProvider) {
	if provider == nil {
		provider = &cassandra_storage.LocalTimeProvider{}
	}
	defaultTimeProviderMu.Lock()
	defer defaultTimeProviderMu.Unlock()
	defaultTimeProvider = provider
}

// ShutdownAllFactories 关闭并清空本包缓存的所有锁工厂。
//
// 用途：更换默认时间源（SetDefaultTimeProvider）、更换客户端/端点之后重建工厂。
//
// 只报告「真实存在的工厂」关闭时的错误：BeanFactory 会缓存初始化失败的 bean
// （Factory 为 nil，Err 为当初的初始化错误），这些历史错误与本次关闭无关，
// 不应让本函数变成"永远返回错误"。缓存清空本身由 BeanFactory 完成。
func ShutdownAllFactories(ctx context.Context) error {
	var errs []error
	// 先记下当前真实存在的工厂 key，ShutdownAll 之后只上报这些 key 的错误
	{
		live := map[*gocql.Session]struct{}{}
		cassandraClientBeanFactory.VisitBeanMap(func(beanMap map[*gocql.Session]*storage_lock_factory.Bean[*gocql.Session]) {
			for key, bean := range beanMap {
				if bean.Factory != nil {
					live[key] = struct{}{}
				}
			}
		})
		for key, err := range cassandraClientBeanFactory.ShutdownAll(ctx) {
			if err == nil {
				continue
			}
			if _, ok := live[key]; ok {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
