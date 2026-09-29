// order-api：Flash Order 最小订单服务（EXP-02）。
// 关注点：MySQL 持久化、事务写路径、探针、优雅退出、结构化日志。
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/warm3snow/prod-system-lab/internal/api"
	"github.com/warm3snow/prod-system-lab/internal/cache"
	"github.com/warm3snow/prod-system-lab/internal/config"
	"github.com/warm3snow/prod-system-lab/internal/observability"
	"github.com/warm3snow/prod-system-lab/internal/ratelimit"
	"github.com/warm3snow/prod-system-lab/internal/resilience"
	"github.com/warm3snow/prod-system-lab/internal/store/mysql"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(log)
	gin.SetMode(gin.ReleaseMode)

	cfg := config.Load()

	// 数据库连接池：EXP-02 先用保守默认，EXP-06 基于实测调整并形成预算。
	db, err := gorm.Open(gormmysql.Open(cfg.DBDSN), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Warn),
	})
	if err != nil {
		log.Error("open db", "err", err)
		os.Exit(1)
	}
	sqlDB, err := db.DB()
	if err != nil {
		log.Error("get sql db", "err", err)
		os.Exit(1)
	}
	// 连接池参数由 env 配置（EXP-06 做 A/B 实验，最终值写入连接预算）
	sqlDB.SetMaxOpenConns(cfg.DBMaxOpenConns)
	sqlDB.SetMaxIdleConns(cfg.DBMaxIdleConns)
	sqlDB.SetConnMaxLifetime(5 * time.Minute)
	observability.RegisterDBStats(db)

	ctx, cancel := context.WithTimeout(context.Background(), cfg.PingTimeout)
	store := mysql.New(db)
	if err := store.InitSchema(ctx); err != nil {
		log.Error("init schema", "err", err)
		os.Exit(1)
	}
	if err := store.Ping(ctx); err != nil {
		log.Error("ping db", "err", err)
		os.Exit(1)
	}
	cancel()

	// 缓存（EXP-07）：Redis 是可选依赖，启动 Ping 失败不阻塞服务，也不永久放弃缓存——
	// 客户端保留（go-redis 连接池按需重连），失败期间读请求带超时降级回源，
	// Redis 就绪后自动恢复命中。连接池有界（PoolSize 20），为 EXP-08 预留资源预算。
	var cch *cache.Client
	if cfg.CacheEnabled {
		// 抑制 go-redis 内部连接池错误日志：Redis 不可用期间每次请求都会产生
		// "failed to dial" 输出淹没业务日志；失败已通过 cache_errors_total 指标观测。
		redis.SetLogger(&logging.VoidLogger{})
		rdb := redis.NewClient(&redis.Options{
			Addr:         cfg.RedisAddr,
			Password:     cfg.RedisPassword,
			DB:           cfg.RedisDB,
			DialTimeout:  cfg.RedisTimeout,
			ReadTimeout:  cfg.RedisTimeout,
			WriteTimeout: cfg.RedisTimeout,
			PoolSize:     cfg.RedisPoolSize,
			MinIdleConns: 5,
			MaxRetries:   1, // 不可用期间快速失败回源，不放大请求耗时
		})
		pingCtx, pingCancel := context.WithTimeout(context.Background(), cfg.RedisTimeout)
		err := rdb.Ping(pingCtx).Err()
		pingCancel()
		if err != nil {
			// 典型场景：order-api 与 Redis 同时启动，Redis 尚未通过 readiness。
			// 保留客户端，请求侧按未命中降级，Redis 就绪后自动恢复。
			log.Warn("redis not ready at startup, cache reads degrade to miss", "err", err)
		}
		cch = cache.New(cache.Config{
			RDB: rdb, TTL: cfg.CacheTTL, NegTTL: cfg.NegCacheTTL, OpTimeout: cfg.RedisTimeout,
			FillDelay: cfg.FillDelay, InvalidateDelay: cfg.InvalidateDelay,
			CoalesceEnabled:     cfg.CoalesceEnabled,
			BackfillMaxConcur:   cfg.BackfillMaxConcur,
			BackfillAcquireTO:   cfg.BackfillAcquireTO,
			BackfillTimeout:     cfg.BackfillTimeout,
			StaleMaxEntries:     cfg.StaleMaxEntries,
			StaleTTL:            cfg.StaleTTL,
			InvalidateQueueSize: cfg.InvalidateQueueSize,
		})
		defer cch.Close()
		log.Info("cache enabled", "addr", cfg.RedisAddr, "ttl", cfg.CacheTTL, "neg_ttl", cfg.NegCacheTTL,
			"pool_size", cfg.RedisPoolSize, "coalesce", cfg.CoalesceEnabled,
			"backfill_max_concur", cfg.BackfillMaxConcur, "backfill_timeout", cfg.BackfillTimeout)
	}

	// EXP-10 积压反压：后台采样 Outbox PENDING 水位，超过预算时下单被明确拒绝。
	// bp 始终创建（limit=0 时 Enabled=false，作为对照实验开关）。
	bp := api.NewBackpressure(store, int64(cfg.OutboxBacklogLimit))
	bpCtx, bpCancel := context.WithCancel(context.Background())
	defer bpCancel()
	go bp.Run(bpCtx, 500*time.Millisecond)

	// EXP-11 准入控制：限流（令牌桶）＋在途上限＋总时间预算。
	// RateLimiter 始终创建（rate=0 时 Allow 永远放行，对照实验开关）。
	adm := api.Admission{
		RateLimiter: ratelimit.New(cfg.RateLimitRPS, cfg.RateLimitBurst),
		MaxInflight: cfg.MaxInflight,
		ReadBudget:  cfg.ReadBudget,
		WriteBudget: cfg.WriteBudget,
	}

	// EXP-12 非关键依赖（商品附加信息）：资源隔离 + 熔断 + 降级。
	// DEP_SIM_ADDR 为空时不创建客户端（/extra 返回 501，不影响其他路由）。
	var dep *resilience.Client
	if cfg.DepSimAddr != "" {
		dep = resilience.NewClient(resilience.DepConfig{
			Name:          "product-extra",
			BaseURL:       cfg.DepSimAddr,
			Timeout:       cfg.DepTimeout,
			PoolSize:      cfg.DepPoolSize,
			AcquireTO:     cfg.DepAcquireTO,
			Isolation:     cfg.DepIsolation,
			FailThreshold: cfg.DepCBFailThresh,
			OpenDuration:  cfg.DepCBOpenDur,
		})
		log.Info("dependency client enabled", "addr", cfg.DepSimAddr,
			"timeout", cfg.DepTimeout, "pool", cfg.DepPoolSize, "isolation", cfg.DepIsolation)
	}

	srv := &http.Server{
		Addr:         cfg.HTTPAddr,
		Handler:      api.NewServer(store, cch, log, bp, adm, dep, cfg.BadMode).Routes(),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}

	// metrics 独立端口：抓取流量不与业务请求混合，避免污染 RED 指标。
	metricsSrv := &http.Server{
		Addr:    ":2112",
		Handler: observability.MetricsHandler(),
	}
	go func() {
		log.Info("metrics listening", "addr", ":2112")
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics listen", "err", err)
			os.Exit(1)
		}
	}()

	go func() {
		log.Info("order-api listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("listen", "err", err)
			os.Exit(1)
		}
	}()

	// 优雅退出：SIGTERM 后停止接收新请求，等待在途请求完成。
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	<-stop

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown", "err", err)
		_ = srv.Close()
	}
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		log.Error("metrics shutdown", "err", err)
	}
	log.Info("order-api stopped")
}
