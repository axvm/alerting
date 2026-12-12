// Package kafka builds the Kafka clients the run modes share.
package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// NewProducer returns a client that produces to topic. Records with the same
// key always land in the same partition, which keeps one symbol's events in
// order.
func NewProducer(brokers []string, topic string) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: new producer: %w", err)
	}
	return client, nil
}

// NewPartitionConsumer returns a client that reads every partition of topic
// by direct assignment, without a consumer group: a restarted process resumes
// at once instead of waiting for the group to expire its previous session.
// next maps a partition to the offset to resume from; partitions missing from
// it start at the beginning.
func NewPartitionConsumer(brokers []string, topic string, partitions int32, next map[int32]int64) (*kgo.Client, error) {
	assignment := make(map[int32]kgo.Offset, partitions)
	for p := int32(0); p < partitions; p++ {
		if offset, ok := next[p]; ok {
			assignment[p] = kgo.NewOffset().At(offset)
		} else {
			assignment[p] = kgo.NewOffset().AtStart()
		}
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: assignment}),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: new consumer: %w", err)
	}
	return client, nil
}

// EnsureTopic creates topic with the given partition count if it is missing.
// An existing topic must already have that many partitions: the key to
// partition mapping depends on the count.
func EnsureTopic(ctx context.Context, brokers []string, topic string, partitions int32) (created bool, err error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return false, fmt.Errorf("kafka: new admin client: %w", err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	_, err = admin.CreateTopic(ctx, partitions, 1, nil, topic)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, kerr.TopicAlreadyExists) {
		return false, fmt.Errorf("kafka: create topic %s: %w", topic, err)
	}

	details, err := admin.ListTopics(ctx, topic)
	if err != nil {
		return false, fmt.Errorf("kafka: describe topic %s: %w", topic, err)
	}
	if got := int32(len(details[topic].Partitions)); got != partitions {
		return false, fmt.Errorf("kafka: topic %s has %d partitions, want %d", topic, got, partitions)
	}
	return false, nil
}
