package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"

	appconfig "github.com/yourorg/ride-admin-service/config/appconfig"
	httpadapter "github.com/yourorg/ride-admin-service/internal/adapter/http"
	grpcoutbound "github.com/yourorg/ride-admin-service/internal/adapter/outbound/grpc"
	appcoupon "github.com/yourorg/ride-admin-service/internal/application/coupon"
	appmember "github.com/yourorg/ride-admin-service/internal/application/member"
	apppricing "github.com/yourorg/ride-admin-service/internal/application/pricing"
	apppromo "github.com/yourorg/ride-admin-service/internal/application/promotion"
	appreport "github.com/yourorg/ride-admin-service/internal/application/report"
	"github.com/yourorg/ride-admin-service/internal/infrastructure/broker"
	"github.com/yourorg/ride-admin-service/internal/infrastructure/cache"
	infragrpc "github.com/yourorg/ride-admin-service/internal/infrastructure/grpc"
	"github.com/yourorg/ride-admin-service/internal/infrastructure/storage"
	httpserver "github.com/yourorg/ride-admin-service/internal/interface/http"
	"github.com/yourorg/ride-admin-service/internal/interface/http/handler"
	adminruntime "github.com/yourorg/ride-admin-service/internal/service_logic/service/admin"
	"github.com/yourorg/ride-admin-service/internal/servicecore"
)

func main() {
	logCfg := zap.NewProductionConfig()
	logCfg.EncoderConfig.TimeKey = "ts"
	logCfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	log, _ := logCfg.Build()
	defer log.Sync()

	log.Info("ride-admin-service starting")

	cfg, cfgErr := appconfig.LoadConfig("./configs/config.yaml")
	if cfgErr != nil {
		log.Warn("failed to load app config, using env fallback", zap.Error(cfgErr))
	}
	version := "v1"
	if cfg != nil && cfg.App.Version != "" {
		version = cfg.App.Version
	}
	health := servicecore.HealthController("ride-admin-service", version)
	log.Info("service health",
		zap.String("service", health.Service),
		zap.String("version", health.Version),
		zap.String("status", health.Status),
	)

	kafkaBrokers := []string{getenv("KAFKA_BROKERS", "localhost:9092")}
	redisCfg := cache.RedisConfig{
		Addrs:        []string{getenv("REDIS_ADDR", "localhost:6379")},
		Password:     getenv("REDIS_PASSWORD", ""),
		DB:           0,
		PoolSize:     20,
		MaxRetries:   3,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	}

	redisStore, err := cache.NewStore(redisCfg, log)
	if err != nil {
		log.Fatal("failed to connect to redis", zap.Error(err))
	}
	defer redisStore.Close()

	kafkaPublisher := broker.NewPublisher(broker.PublisherConfig{
		Brokers:      kafkaBrokers,
		MaxRetries:   3,
		RetryBackoff: 500 * time.Millisecond,
		BatchSize:    100,
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: -1,
	}, log)
	defer kafkaPublisher.Close()

	natsPublisher, err := broker.NewNATSProtoPublisher(broker.NATSPublisherConfig{
		URL:       getenv("NATS_URL", "nats://localhost:4222"),
		ClientID:  "ride-admin-service",
		Stream:    getenv("NATS_STREAM", "ADMIN_EVENTS"),
		Subjects:  []string{getenv("NATS_SUBJECT_WILDCARD", "admin.>")},
		PublishTO: 3 * time.Second,
	}, log)
	if err != nil {
		log.Warn("failed to init nats publisher, fallback to kafka only", zap.Error(err))
	}
	if natsPublisher != nil {
		defer natsPublisher.Close()
	}
	eventPublisher := broker.NewCompositePublisher(kafkaPublisher, natsPublisher)

	grpcPool := infragrpc.NewClientPool(log)
	defer grpcPool.Close()

	serviceEndpoints := []infragrpc.ServiceEndpoint{
		{Name: "coupon-service", Address: serviceAddr(cfg, "COUPON_SVC_ADDR", "localhost:9001", func(c *appconfig.Config) string { return c.Services.CouponService })},
		{Name: "promotion-service", Address: serviceAddr(cfg, "PROMOTION_SVC_ADDR", "localhost:9002", func(c *appconfig.Config) string { return c.Services.PromotionService })},
		{Name: "member-service", Address: serviceAddr(cfg, "MEMBER_SVC_ADDR", "localhost:9003", func(c *appconfig.Config) string { return c.Services.MemberService })},
		{Name: "pricing-signals-service", Address: serviceAddr(cfg, "PRICING_SIGNALS_SVC_ADDR", "localhost:9014", func(c *appconfig.Config) string { return c.Services.PricingSignalsService })},
		{Name: "partner-service", Address: serviceAddr(cfg, "PARTNER_SVC_ADDR", "localhost:9005", func(c *appconfig.Config) string { return c.Services.PartnerService })},
		{Name: "notification-service", Address: serviceAddr(cfg, "NOTIFICATION_SVC_ADDR", "localhost:9006", func(c *appconfig.Config) string { return c.Services.NotifService })},
	}
	for _, ep := range serviceEndpoints {
		if _, err := grpcPool.Connect(ep); err != nil {
			log.Warn("failed to connect to service, will retry on first call", zap.String("service", ep.Name), zap.Error(err))
		}
	}

	s3Store := storage.NewS3Store(nil, storage.S3Config{
		Bucket:     getenv("S3_BUCKET", "ride-admin-media"),
		Region:     getenv("AWS_REGION", "ap-southeast-1"),
		CDNBaseURL: getenv("CDN_BASE_URL", ""),
	}, log)

	couponAuditLogger := &couponAuditLoggerAdapter{publisher: eventPublisher}
	memberAuditLogger := &memberAuditLoggerAdapter{publisher: eventPublisher}

	couponRepo := &stubCouponRepo{}
	couponClient := grpcoutbound.NewCouponAdapter(getConn(grpcPool, "coupon-service", log), log)
	couponSvc := appcoupon.NewService(couponRepo, couponClient, eventPublisher, couponAuditLogger, log)

	promoRepo := &stubPromoRepo{}
	promoClient := grpcoutbound.NewPromotionAdapter(getConn(grpcPool, "promotion-service", log), log)
	promoSvc := apppromo.NewService(promoRepo, s3Store, promoClient, eventPublisher, log)

	userRepo := &stubUserRepo{}
	driverRepo := &stubDriverRepo{}
	memberClient := &stubMemberClient{}
	memberSvc := appmember.NewService(userRepo, driverRepo, memberClient, eventPublisher, memberAuditLogger, log)

	pricingRepo := &stubPricingRepo{}
	zoneRepo := &stubZoneRepo{}
	pricingClient := grpcoutbound.NewPricingSignalsAdapter(getConn(grpcPool, "pricing-signals-service", log), log)
	pricingSvc := apppricing.NewService(pricingRepo, zoneRepo, &pricingCacheAdapter{store: redisStore}, eventPublisher, pricingClient, log)

	reportDataSrc := &stubReportDataSource{}
	reportSvc := appreport.NewService(&stubReportRepo{}, reportDataSrc, s3Store, log)

	couponH := handler.NewCouponHandler(couponSvc, log)
	promoH := handler.NewPromotionHandler(promoSvc, log)
	memberH := handler.NewMemberHandler(memberSvc, log)
	pricingH := handler.NewPricingHandler(pricingSvc, log)
	reportH := handler.NewReportHandler(reportSvc, log)
	notifDispatcher := grpcoutbound.NewNotificationAdapter(getConn(grpcPool, "notification-service", log), log)
	notifH := handler.NewNotificationHandler(eventPublisher, notifDispatcher, log)

	adminLoader := &redisAdminLoader{cache: redisStore}

	httpSrv := httpserver.NewServer(
		httpserver.ServerConfig{
			Addr:            getenv("HTTP_ADDR", ":8080"),
			ReadTimeout:     15 * time.Second,
			WriteTimeout:    30 * time.Second,
			ShutdownTimeout: 10 * time.Second,
			JWTSecret:       []byte(getenv("JWT_SECRET", "change-me-in-production")),
			JWTIssuer:       getenv("JWT_ISSUER", "ride-admin-service"),
			RateLimit:       100,
			RateLimitWindow: time.Minute,
		},
		httpserver.Dependencies{
			CouponHandler:       couponH,
			PromotionHandler:    promoH,
			MemberHandler:       memberH,
			PricingHandler:      pricingH,
			ReportHandler:       reportH,
			NotificationHandler: notifH,
			AdminLoader:         adminLoader,
			RateLimiter:         redisStore,
			Publisher:           eventPublisher,
		},
		log,
	)

	runCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	runtimeSvc := adminruntime.NewRuntimeService(httpadapter.NewServerAdapter(httpSrv))
	errCh := make(chan error, 1)
	go func() {
		errCh <- runtimeSvc.StartService(runCtx)
	}()

	log.Info("ride-admin-service ready")
	select {
	case <-runCtx.Done():
		log.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil {
			log.Error("runtime service stopped", zap.Error(err))
		}
	}

	log.Info("shutdown complete")
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func serviceAddr(cfg *appconfig.Config, envKey, fallback string, cfgSelector func(*appconfig.Config) string) string {
	if v := os.Getenv(envKey); v != "" {
		return v
	}
	if cfg != nil {
		if v := cfgSelector(cfg); v != "" {
			return v
		}
	}
	return fallback
}

func getConn(pool *infragrpc.ClientPool, name string, log *zap.Logger) *grpc.ClientConn {
	conn, err := pool.Get(name)
	if err != nil {
		log.Warn("grpc connection not ready; adapter will run in degraded mode", zap.String("service", name), zap.Error(err))
		return nil
	}
	return conn
}

type (
	stubCouponRepo       struct{}
	stubCouponClient     struct{}
	stubPromoRepo        struct{}
	stubPromoClient      struct{}
	stubUserRepo         struct{}
	stubDriverRepo       struct{}
	stubMemberClient     struct{}
	stubPricingRepo      struct{}
	stubZoneRepo         struct{}
	stubPricingClient    struct{}
	stubReportRepo       struct{}
	stubReportDataSource struct{}
)
