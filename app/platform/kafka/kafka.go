// Package kafka builds the Kafka clients the run modes share.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// MaxMessageBytes is the largest record the topic accepts. A request to
// POST /eval/ticks travels as one record so that it is applied as a whole,
// and such a request may carry many thousands of ticks.
const MaxMessageBytes = 64 << 20

// partitioner maps a record key to a partition. The producer and PartitionOf
// share it, so both always agree on where a symbol lives.
var partitioner = kgo.StickyKeyPartitioner(nil)

// PartitionOf returns the partition of a topic with the given partition
// count that records with this key land in.
func PartitionOf(key string, partitions int32) int32 {
	return int32(partitioner.ForTopic("").Partition(&kgo.Record{Key: []byte(key)}, int(partitions)))
}

// Shard is one engine's share of a topic: of Count engines, the one with
// this Index owns every partition whose number leaves Index when divided by
// Count. Each partition has exactly one owner.
type Shard struct {
	Index, Count int32
}

// Owns reports whether the partition belongs to this shard.
func (s Shard) Owns(partition int32) bool {
	return partition%s.Count == s.Index
}

// Partitions returns the shard's partitions of a topic with total of them.
func (s Shard) Partitions(total int32) []int32 {
	var owned []int32
	for p := int32(0); p < total; p++ {
		if s.Owns(p) {
			owned = append(owned, p)
		}
	}
	return owned
}

// NewProducer returns a client that produces to topic. Records with the same
// key always land in the same partition, which keeps one symbol's events in
// order.
func NewProducer(brokers []string, topic string) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RecordPartitioner(partitioner),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
		kgo.ProducerBatchMaxBytes(MaxMessageBytes),
		kgo.BrokerMaxWriteBytes(2*MaxMessageBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: new producer: %w", err)
	}
	return client, nil
}

// NewPartitionConsumer returns a client that reads the given partitions of
// topic by direct assignment, without a consumer group: a restarted process
// resumes at once instead of waiting for the group to expire its previous
// session. next maps a partition to the offset to resume from; partitions
// missing from it start at the beginning.
func NewPartitionConsumer(brokers []string, topic string, partitions []int32, next map[int32]int64) (*kgo.Client, error) {
	assignment := make(map[int32]kgo.Offset, len(partitions))
	for _, p := range partitions {
		if offset, ok := next[p]; ok {
			assignment[p] = kgo.NewOffset().At(offset)
		} else {
			assignment[p] = kgo.NewOffset().AtStart()
		}
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: assignment}),
		kgo.FetchMaxBytes(2*MaxMessageBytes),
		kgo.FetchMaxPartitionBytes(MaxMessageBytes),
		kgo.BrokerMaxReadBytes(4*MaxMessageBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: new consumer: %w", err)
	}
	return client, nil
}

// EnsureTopic creates topic with the given partition count if it is missing,
// and makes it accept records of up to MaxMessageBytes either way.
// An existing topic must already have that many partitions: the key to
// partition mapping depends on the count.
func EnsureTopic(ctx context.Context, brokers []string, topic string, partitions int32) (created bool, err error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return false, fmt.Errorf("kafka: new admin client: %w", err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	maxBytes := strconv.Itoa(MaxMessageBytes)
	_, err = admin.CreateTopic(ctx, partitions, 1, map[string]*string{"max.message.bytes": &maxBytes}, topic)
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
	alter := []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "max.message.bytes", Value: &maxBytes}}
	responses, err := admin.AlterTopicConfigs(ctx, alter, topic)
	if err != nil {
		return false, fmt.Errorf("kafka: configure topic %s: %w", topic, err)
	}
	for _, response := range responses {
		if response.Err != nil {
			return false, fmt.Errorf("kafka: configure topic %s: %w", topic, response.Err)
		}
	}
	return false, nil
}
