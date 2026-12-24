package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type startupOffsets struct {
	checkpoints       CheckpointStore
	registrationTopic string
	registrationReady chan struct{}
	initial           map[string]map[int32]kgo.Offset
	listEndOffsets    func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error)
}

func (s *startupOffsets) adjust(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	if s.initial == nil {
		s.initial = make(map[string]map[int32]kgo.Offset)
	}
	if s.checkpoints != nil {
		positions, err := s.checkpoints.Checkpoints(ctx)
		if err != nil {
			return nil, fmt.Errorf("load Kafka checkpoints: %w", err)
		}
		s.restore(positions)
	}
	pending := make(map[string]map[int32]kgo.Offset)
	for topic, partitions := range offsets {
		for partition, offset := range partitions {
			if _, ok := s.initial[topic][partition]; ok {
				continue
			}
			if topic == s.registrationTopic && len(s.initial[topic]) != 0 {
				continue
			}
			if pending[topic] == nil {
				pending[topic] = make(map[int32]kgo.Offset)
			}
			pending[topic][partition] = offset
		}
	}

	registrationWasReady := len(s.initial[s.registrationTopic]) != 0
	if len(pending) != 0 {
		positions, err := s.listEndOffsets(ctx, pending)
		if err != nil {
			return nil, err
		}
		if s.checkpoints != nil {
			var initial []domain.KafkaPosition
			for topic, partitions := range positions {
				if topic == s.registrationTopic {
					continue
				}
				for partition, offset := range partitions {
					initial = append(initial, domain.KafkaPosition{Topic: topic, Partition: partition, NextOffset: offset.EpochOffset().Offset})
				}
			}
			if len(initial) > 0 {
				if err := s.checkpoints.InitCheckpoints(ctx, initial); err != nil {
					return nil, fmt.Errorf("save initial Kafka checkpoints: %w", err)
				}
			}
		}
		for topic, partitions := range positions {
			if s.initial[topic] == nil {
				s.initial[topic] = make(map[int32]kgo.Offset)
			}
			for partition, offset := range partitions {
				s.initial[topic][partition] = offset
			}
		}
	}

	for topic, partitions := range offsets {
		for partition := range partitions {
			offset, ok := s.initial[topic][partition]
			if !ok {
				offset = kgo.NewOffset().AtStart()
			}
			partitions[partition] = offset
		}
	}
	if !registrationWasReady && len(s.initial[s.registrationTopic]) != 0 {
		// Pin the offsets before publishing so a fast registration reply stays readable.
		close(s.registrationReady)
	}
	return offsets, nil
}

func (s *startupOffsets) restore(positions []domain.KafkaPosition) {
	for _, position := range positions {
		if position.Topic == s.registrationTopic {
			continue
		}
		if s.initial[position.Topic] == nil {
			s.initial[position.Topic] = make(map[int32]kgo.Offset)
		}
		s.initial[position.Topic][position.Partition] = kgo.NewOffset().At(position.NextOffset)
	}
}

func listEndOffsets(ctx context.Context, client *kgo.Client, assigned map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	request := kmsg.NewPtrListOffsetsRequest()
	for topic, partitions := range assigned {
		topicRequest := kmsg.ListOffsetsRequestTopic{Topic: topic}
		for partition := range partitions {
			partitionRequest := kmsg.NewListOffsetsRequestTopicPartition()
			partitionRequest.Partition = partition
			partitionRequest.Timestamp = -1 // Latest offset in the partition.
			topicRequest.Partitions = append(topicRequest.Partitions, partitionRequest)
		}
		request.Topics = append(request.Topics, topicRequest)
	}
	offsets := make(map[string]map[int32]kgo.Offset, len(assigned))
	for _, shard := range client.RequestSharded(ctx, request) {
		if shard.Err != nil {
			return nil, shard.Err
		}
		response := shard.Resp.(*kmsg.ListOffsetsResponse)
		for _, topicResponse := range response.Topics {
			topic := topicResponse.Topic
			if offsets[topic] == nil {
				offsets[topic] = make(map[int32]kgo.Offset)
			}
			for _, partition := range topicResponse.Partitions {
				if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
					return nil, fmt.Errorf("list end offset for %s partition %d: %w", topic, partition.Partition, err)
				}
				if partition.Offset < 0 {
					return nil, fmt.Errorf("invalid end offset for %s partition %d: %d", topic, partition.Partition, partition.Offset)
				}
				offsets[topic][partition.Partition] = kgo.NewOffset().At(partition.Offset)
			}
		}
	}
	for topic, partitions := range assigned {
		for partition := range partitions {
			if _, ok := offsets[topic][partition]; !ok {
				return nil, fmt.Errorf("missing end offset for %s partition %d", topic, partition)
			}
		}
	}
	return offsets, nil
}
