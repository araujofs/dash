package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"dash/client"
	"dash/message"
)

func main() {
	log.SetFlags(0)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch {
	case len(os.Args) == 1:
		err = runDemo(ctx)
	case len(os.Args) == 2 && os.Args[1] == "broker":
		err = runBroker(ctx)
	default:
		err = fmt.Errorf("uso: go run ./cmd/demo")
	}
	if err != nil {
		log.Fatal(err)
	}
}

func runDemo(parent context.Context) error {
	dataDir, err := os.MkdirTemp("", "dash-demo-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dataDir)
	configs, err := demoBrokerConfigs(dataDir)
	if err != nil {
		return err
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(parent, 40*time.Second)
	brokers := make(map[uint16]*exec.Cmd, len(configs))
	defer func() {
		cancel()
		for _, broker := range brokers {
			_ = broker.Wait()
		}
	}()
	for _, config := range configs {
		broker, err := startBroker(ctx, executable, config)
		if err != nil {
			return err
		}
		brokers[config.ID] = broker
	}
	if err := waitFor(ctx, func() bool {
		for _, config := range configs {
			if !brokerListening(ctx, config) {
				return false
			}
		}
		return true
	}); err != nil {
		return fmt.Errorf("aguardando os três brokers: %w", err)
	}

	bootstrap := []string{configs[0].tcpAddress()}
	publisher := client.New("publicador", bootstrap)
	subscriber := client.New("assinante", bootstrap)
	for _, connection := range []*client.Client{publisher, subscriber} {
		connection.Timeout = 700 * time.Millisecond
		connection.RetryInterval = 60 * time.Millisecond
		defer connection.Close()
		if err := connection.Connect(ctx); err != nil {
			return fmt.Errorf("conectar %s: %w", connection.Name, err)
		}
	}
	key, err := publisher.CreateTopic(ctx, "pedidos")
	if err != nil {
		return fmt.Errorf("criar tópico pedidos: %w", err)
	}
	if err := waitFor(ctx, func() bool {
		_, err := subscriber.Resolve(key)
		return err == nil
	}); err != nil {
		return fmt.Errorf("aguardando a rota de pedidos no assinante: %w", err)
	}
	if err := subscriber.Subscribe(ctx, key); err != nil {
		return fmt.Errorf("assinar tópico pedidos: %w", err)
	}
	fmt.Printf("Tópico pedidos criado e assinado | LogicalID=%s\n", key)

	home, err := publishAndReceive(ctx, publisher, subscriber, key, "Antes da queda", "pedido 1", func(uint16) bool { return true })
	if err != nil {
		return err
	}
	for _, config := range configs {
		if config.ID != home {
			if err := waitForReplica(ctx, config, key); err != nil {
				return err
			}
		}
	}
	fmt.Printf("Derrubando broker %d (PID %d)\n", home, brokers[home].Process.Pid)
	if err := brokers[home].Process.Kill(); err != nil {
		return fmt.Errorf("derrubar broker %d: %w", home, err)
	}
	_ = brokers[home].Wait()
	delete(brokers, home)
	if _, err := publishAndReceive(ctx, publisher, subscriber, key, "Após a queda", "pedido 2", func(id uint16) bool { return id != home }); err != nil {
		return err
	}

	fmt.Printf("Reiniciando broker %d com o mesmo diretório de dados\n", home)
	broker, err := startBroker(ctx, executable, configs[home-1])
	if err != nil {
		return err
	}
	brokers[home] = broker
	if _, err := publishAndReceive(ctx, publisher, subscriber, key, "Após o retorno", "pedido 3", func(id uint16) bool { return id == home }); err != nil {
		return err
	}
	fmt.Println("Demonstração concluída. Encerrando os brokers.")
	return nil
}

func waitFor(ctx context.Context, ready func() bool) error {
	ticker := time.NewTicker(35 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return nil
}

func waitForReplica(ctx context.Context, config brokerConfig, key string) error {
	observer := client.New("observador", []string{config.tcpAddress()})
	defer observer.Close()
	if err := observer.Connect(ctx); err != nil {
		return fmt.Errorf("consultar broker %d: %w", config.ID, err)
	}
	if err := waitFor(ctx, func() bool {
		_, err := observer.Resolve(key)
		return err == nil
	}); err != nil {
		return fmt.Errorf("aguardando replicação no broker %d: %w", config.ID, err)
	}
	return nil
}

func publishAndReceive(ctx context.Context, publisher, subscriber *client.Client, key, phase, payload string, matchesBroker func(uint16) bool) (uint16, error) {
	var route message.TopicRoute
	if err := waitFor(ctx, func() bool {
		pubRoute, pubErr := publisher.Resolve(key)
		subRoute, subErr := subscriber.Resolve(key)
		if pubErr != nil || subErr != nil || pubRoute != subRoute || !matchesBroker(pubRoute.BrokerID) || !subscriber.SubscriptionReady(key) {
			return false
		}
		route = pubRoute
		return true
	}); err != nil {
		return 0, fmt.Errorf("%s, aguardando rota e inscrição: %w", phase, err)
	}
	if err := publisher.Publish(ctx, key, payload); err != nil {
		return 0, fmt.Errorf("%s, publicar: %w", phase, err)
	}
	receiveCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	msg, err := subscriber.Receive(receiveCtx)
	if err != nil {
		return 0, fmt.Errorf("%s, receber: %w", phase, err)
	}
	if msg.LogicalID != key || msg.Topic != route.TopicID || msg.Name != publisher.Name || msg.Payload != payload {
		return 0, fmt.Errorf("%s, mensagem inesperada: %+v", phase, msg)
	}
	fmt.Printf("%s | broker=%d | tópico local=%d | LogicalID=%s | recebido=%q\n", phase, route.BrokerID, msg.Topic, msg.LogicalID, msg.Payload)
	return route.BrokerID, nil
}
