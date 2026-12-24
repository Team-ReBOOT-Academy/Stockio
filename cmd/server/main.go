package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	httpAdapter "github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/http"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/identity"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/kafka"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/postgres"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/config"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/ports"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/usecases"
)

const version = "1.0.0"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	env, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	migrationCtx, cancelMigration := context.WithTimeout(context.Background(), 30*time.Second)
	store, err := postgres.Open(migrationCtx, env.DatabaseURL, env.AccountID, env.StrategyID, env.KafkaBrokers, env.KafkaGroupID, env.CandleTopic)
	cancelMigration()
	if err != nil {
		logger.Error("failed to open strategy database", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	kafkaClient, err := kafka.NewClient(kafka.Config{
		Checkpoints:               store,
		Brokers:                   env.KafkaBrokers,
		Username:                  env.KafkaUsername,
		Password:                  env.KafkaPassword,
		ConsumerGroupID:           env.KafkaGroupID,
		CandleTopic:               env.CandleTopic,
		RegistrationResultTopic:   env.RegistrationResultTopic,
		RecommendationResultTopic: env.RecommendationResultTopic,
	}, logger)
	if err != nil {
		logger.Error("failed to create kafka client", "error", err)
		os.Exit(1)
	}
	defer kafkaClient.Close()

	strategyService := usecases.NewStrategyService(usecases.Config{
		AllowOutsideSession:     env.AllowOutsideSession,
		RegistrationResultTopic: env.RegistrationResultTopic,
		RecommendationTopic:     env.RecommendationTopic,
		HeartbeatTopic:          env.HeartbeatTopic,
		AccountSecretKey:        env.AccountSecretKey,
		AccountID:               env.AccountID,
		AccountName:             env.AccountName,
		GroupID:                 env.GroupID,
		StrategyID:              env.StrategyID,
		StrategyName:            env.StrategyName,
		ServiceName:             env.ServiceName,
	}, kafkaClient, kafkaClient, identity.UUIDGenerator{}, logger, store)
	var strategyRunner ports.StrategyRunner = strategyService

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errChan := make(chan error, 1)
	go func() {
		errChan <- strategyRunner.Run(ctx)
	}()

	mux := http.NewServeMux()
	healthService := usecases.NewHealthService(env.ServiceName, version)
	mux.HandleFunc("/health", httpAdapter.HealthHandler(healthService))

	server := &http.Server{
		Addr:    env.HTTPPort,
		Handler: mux,
	}

	go func() {
		logger.Info("starting http server", "port", env.HTTPPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server error", "error", err)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errChan:
		logger.Error("strategy service failed", "error", err)
		cancel()
	case sig := <-sigChan:
		logger.Info("received signal, shutting down", "signal", sig)
		cancel()
		<-errChan
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", "error", err)
	}

	logger.Info("shutdown complete")
}
