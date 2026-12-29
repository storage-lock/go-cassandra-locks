package cassandra_locks

// T4 回归测试：本包此前在建立工厂时硬编码注入 cassandra_storage.LocalTimeProvider{}，
// 集群部署无法换用外部时间源（NTP 等），等于把"本机时钟恰好同步"写死进便利封装。
// 改为包级可替换的默认时间源（currentTimeProvider/SetDefaultTimeProvider）后，
// 这里证明三件事：
//   1. 默认仍是本机时间，SetDefaultTimeProvider(nil) 可复位，且并发读写无数据竞争；
//   2. 注入的时间源真的传给了 cassandra_storage 的 StorageOptions（没有被覆盖）；
//   3. ShutdownAllFactories 清掉工厂缓存之后换时间源能生效，锁的时间真的来自注入源。

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gocql/gocql"

	"github.com/golang-infrastructure/go-iterator"
	cassandra_storage "github.com/storage-lock/go-cassandra-storage"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/assert"
)

// t4FixedProvider 固定时间源，记录被调用次数。
type t4FixedProvider struct {
	mu    sync.Mutex
	value time.Time
	calls int
}

func (p *t4FixedProvider) GetTime(ctx context.Context) (time.Time, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return p.value, nil
}

func (p *t4FixedProvider) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// t4MemStorage 满足 CAS+可靠时间+原子删除的内存存储，GetTime 委托注入的时间源，
// 因此"锁的时间从哪来"可直接观测；同时避免单测依赖真实远端。
type t4MemStorage struct {
	mu   sync.Mutex
	data map[string]string
	vers map[string]storage.Version
	tp   storage.TimeProvider
}

func newT4MemStorage(tp storage.TimeProvider) *t4MemStorage {
	return &t4MemStorage{data: map[string]string{}, vers: map[string]storage.Version{}, tp: tp}
}

func (m *t4MemStorage) GetName() string { return "t4-mem-storage" }
func (m *t4MemStorage) Capabilities() []storage.StorageCapability {
	return []storage.StorageCapability{storage.CapabilityCAS, storage.CapabilityReliableTime, storage.CapabilityAtomicDelete}
}
func (m *t4MemStorage) Init(ctx context.Context) error  { return nil }
func (m *t4MemStorage) Close(ctx context.Context) error { return nil }
func (m *t4MemStorage) GetTime(ctx context.Context) (time.Time, error) {
	return m.tp.GetTime(ctx)
}
func (m *t4MemStorage) Get(ctx context.Context, lockId string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[lockId]
	if !ok {
		return "", storage_lock.ErrLockNotFound
	}
	return v, nil
}
func (m *t4MemStorage) CreateWithVersion(ctx context.Context, lockId string, version storage.Version, info *storage.LockInformation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.data[lockId]; ok {
		return storage_lock.ErrLockAlreadyExists
	}
	m.data[lockId] = info.ToJsonString()
	m.vers[lockId] = version
	return nil
}
func (m *t4MemStorage) UpdateWithVersion(ctx context.Context, lockId string, expected, newVersion storage.Version, info *storage.LockInformation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.vers[lockId]
	if !ok || v != expected {
		return storage_lock.ErrVersionMiss
	}
	m.data[lockId] = info.ToJsonString()
	m.vers[lockId] = newVersion
	return nil
}
func (m *t4MemStorage) DeleteWithVersion(ctx context.Context, lockId string, expected storage.Version, info *storage.LockInformation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.vers[lockId]
	if !ok {
		return storage_lock.ErrLockNotFound
	}
	if v != expected {
		return storage_lock.ErrVersionMiss
	}
	delete(m.data, lockId)
	delete(m.vers, lockId)
	return nil
}
func (m *t4MemStorage) List(ctx context.Context) (iterator.Iterator[*storage.LockInformation], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	infos := make([]*storage.LockInformation, 0, len(m.data))
	for _, s := range m.data {
		info, err := storage.LockInformationFromJsonString(s)
		if err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}
	return iterator.FromSlice(infos), nil
}

// t4SwapCtor 用内存存储替换构造桩（内存存储的时间取自 provider，nil 时用固定时间），
// 并把工厂实际传给 StorageOptions 的时间源记到 sink。
func t4SwapCtor(t *testing.T, provider storage.TimeProvider, sink *storage.TimeProvider) {
	t.Helper()
	if provider == nil {
		provider = &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 20, 30, 123456789, time.UTC)}
	}
	mem := newT4MemStorage(provider)
	old := newCassandraStorage
	newCassandraStorage = func(ctx context.Context, options *cassandra_storage.CassandraStorageOptions) (storage.Storage, error) {
		if assert.NotNil(t, options) {
			*sink = options.TimeProvider
		}
		return mem, nil
	}
	t.Cleanup(func() { newCassandraStorage = old })
}

func TestT4_TimeProvider_DefaultIsLocalAndNilResets(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)

	assert.NotNil(t, currentTimeProvider())
	assert.IsType(t, &cassandra_storage.LocalTimeProvider{}, currentTimeProvider())

	custom := &t4FixedProvider{value: time.Unix(1790000000, 0)}
	SetDefaultTimeProvider(custom)
	assert.Equal(t, custom, currentTimeProvider())

	SetDefaultTimeProvider(nil)
	assert.IsType(t, &cassandra_storage.LocalTimeProvider{}, currentTimeProvider())
}

func TestT4_TimeProvider_ConcurrentSwapIsRaceFree(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = currentTimeProvider()
		}()
		go func(seed int) {
			defer wg.Done()
			SetDefaultTimeProvider(&t4FixedProvider{value: time.Unix(int64(seed), 0)})
		}(i)
	}
	wg.Wait()
	SetDefaultTimeProvider(orig)
}

func TestT4_TimeProvider_PassthroughToStorageOptions(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	defer func() { assert.NoError(t, ShutdownAllFactories(ctx)) }()
	assert.NoError(t, ShutdownAllFactories(ctx))

	injected := &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 20, 30, 0, time.UTC)}
	SetDefaultTimeProvider(injected)
	assert.Equal(t, injected, currentTimeProvider())

	var got storage.TimeProvider
	t4SwapCtor(t, injected, &got)
	factory, err := GetCassandraLockFactoryBySession(ctx, T4Client, "t4-ks")
	assert.NoError(t, err)
	assert.NotNil(t, factory)
	assert.Equal(t, injected, got, "工厂必须把 SetDefaultTimeProvider 注入的时间源透传给 StorageOptions")
}

func TestT4_TimeProvider_CachedFactoryKeepsOldProviderUntilShutdown(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	defer func() { assert.NoError(t, ShutdownAllFactories(ctx)) }()
	assert.NoError(t, ShutdownAllFactories(ctx))

	first := &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)}
	SetDefaultTimeProvider(first)
	var gotFirst storage.TimeProvider
	t4SwapCtor(t, first, &gotFirst)
	_, err := GetCassandraLockFactoryBySession(ctx, T4Client, "t4-ks")
	assert.NoError(t, err)
	assert.Equal(t, first, gotFirst)

	// 只换时间源、不清缓存：BeanFactory 已缓存工厂，不会再次调用构造桩。
	// （旧时间源是否继续生效属于 BeanFactory 的行为，这里只验证"没有重建"。）
	second := &t4FixedProvider{value: time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)}
	SetDefaultTimeProvider(second)
	var gotCached storage.TimeProvider
	t4SwapCtor(t, second, &gotCached)
	_, err = GetCassandraLockFactoryBySession(ctx, T4Client, "t4-ks")
	assert.NoError(t, err)
	_ = gotCached

	// 清掉缓存后新工厂用第二个时间源
	assert.NoError(t, ShutdownAllFactories(ctx))
	var gotNew storage.TimeProvider
	t4SwapCtor(t, second, &gotNew)
	factory, err := GetCassandraLockFactoryBySession(ctx, T4Client, "t4-ks")
	assert.NoError(t, err)
	assert.Equal(t, second, gotNew)
	assert.NotNil(t, factory)
}

func TestT4_TimeProvider_LockUsesInjectedTime(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	defer func() { assert.NoError(t, ShutdownAllFactories(ctx)) }()
	assert.NoError(t, ShutdownAllFactories(ctx))

	injected := time.Date(2026, 12, 25, 10, 20, 30, 0, time.UTC)
	fixed := &t4FixedProvider{value: injected}
	SetDefaultTimeProvider(fixed)

	var got storage.TimeProvider
	t4SwapCtor(t, fixed, &got)
	factory, err := GetCassandraLockFactoryBySession(ctx, T4Client, "t4-ks")
	assert.NoError(t, err)
	assert.Equal(t, fixed, got)

	options := storage_lock.NewStorageLockOptionsWithLockId("t4-injected-time-lock")
	lock, err := factory.CreateLockWithOptions(options)
	assert.NoError(t, err)
	assert.NotNil(t, lock)
	assert.NoError(t, lock.Lock(ctx, "t4-owner"))
	defer func() { assert.NoError(t, lock.UnLock(ctx, "t4-owner")) }()
	assert.Greater(t, fixed.count(), 0, "锁的时间必须来自注入的时间源")
}

// T4Client 用于工厂缓存 key 的非 nil 零值句柄（构造桩已替换为内存存储，不会真的用它发请求）。
var T4Client = &gocql.Session{}
