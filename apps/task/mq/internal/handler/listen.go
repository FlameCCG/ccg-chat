package handler

import (
	"context"
	"fmt"
	"sync"

	"ccg-chat/apps/task/mq/internal/handler/command"
	"ccg-chat/apps/task/mq/internal/svc"
	"ccg-chat/pkg/kafkax"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
)

type Listen struct {
	services []service.Service
}

func NewListen(svcCtx *svc.ServiceContext) (*Listen, error) {
	chatHandler := command.NewChat(svcCtx)
	chatConsumer, err := kafkax.NewConsumer(kafkax.ConsumerConfig{
		Brokers:          svcCtx.Config.Kafka.Brokers,
		GroupID:          svcCtx.Config.Kafka.ChatConsumerGroup,
		Topics:           []string{svcCtx.Config.Kafka.ChatCommandTopic},
		DeadLetterTopics: map[string]string{svcCtx.Config.Kafka.ChatCommandTopic: svcCtx.Config.Kafka.ChatDeadLetter},
		Concurrency:      4,
		QueueCapacity:    256,
		Handler:          chatHandler.Handle,
	})
	if err != nil {
		return nil, fmt.Errorf("creating chat command consumer: %w", err)
	}
	readHandler := command.NewRead(svcCtx)
	readConsumer, err := kafkax.NewConsumer(kafkax.ConsumerConfig{
		Brokers:          svcCtx.Config.Kafka.Brokers,
		GroupID:          svcCtx.Config.Kafka.ReadConsumerGroup,
		Topics:           []string{svcCtx.Config.Kafka.ReadCommandTopic},
		DeadLetterTopics: map[string]string{svcCtx.Config.Kafka.ReadCommandTopic: svcCtx.Config.Kafka.ReadDeadLetter},
		Concurrency:      4,
		QueueCapacity:    256,
		Handler:          readHandler.Handle,
	})
	if err != nil {
		_ = chatConsumer.Close()
		return nil, fmt.Errorf("creating read command consumer: %w", err)
	}
	return &Listen{services: []service.Service{
		newBackgroundService("chat command consumer", chatConsumer.Run, chatConsumer.Close),
		newBackgroundService("read command consumer", readConsumer.Run, readConsumer.Close),
	}}, nil
}

func (l *Listen) Services() []service.Service {
	return l.services
}

type backgroundService struct {
	name   string
	run    func(context.Context) error
	close  func() error
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newBackgroundService(name string, run func(context.Context) error, close func() error) *backgroundService {
	return &backgroundService{name: name, run: run, close: close}
}

func (s *backgroundService) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.wg.Add(1)
	defer s.wg.Done()
	if err := s.run(ctx); err != nil && ctx.Err() == nil {
		logx.Errorf("%s stopped: %v", s.name, err)
	}
}

func (s *backgroundService) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
	if s.close != nil {
		_ = s.close()
	}
	s.wg.Wait()
}
