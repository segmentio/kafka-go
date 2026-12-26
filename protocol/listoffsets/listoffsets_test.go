package listoffsets_test

import (
	"io"
	"testing"

	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/listoffsets"
	"github.com/segmentio/kafka-go/protocol/prototest"
	"github.com/stretchr/testify/require"
)

const (
	v1 = 1
	v4 = 4
)

func TestListOffsetsRequest(t *testing.T) {
	prototest.TestRequest(t, v1, &listoffsets.Request{
		ReplicaID: 1,
		Topics: []listoffsets.RequestTopic{
			{
				Topic: "topic-1",
				Partitions: []listoffsets.RequestPartition{
					{Partition: 0, Timestamp: 1e9},
					{Partition: 1, Timestamp: 1e9},
					{Partition: 2, Timestamp: 1e9},
				},
			},
		},
	})

	prototest.TestRequest(t, v4, &listoffsets.Request{
		ReplicaID:      1,
		IsolationLevel: 2,
		Topics: []listoffsets.RequestTopic{
			{
				Topic: "topic-1",
				Partitions: []listoffsets.RequestPartition{
					{Partition: 0, Timestamp: 1e9},
					{Partition: 1, Timestamp: 1e9},
					{Partition: 2, Timestamp: 1e9},
				},
			},
			{
				Topic: "topic-2",
				Partitions: []listoffsets.RequestPartition{
					{Partition: 0, CurrentLeaderEpoch: 10, Timestamp: 1e9},
					{Partition: 1, CurrentLeaderEpoch: 11, Timestamp: 1e9},
					{Partition: 2, CurrentLeaderEpoch: 12, Timestamp: 1e9},
				},
			},
		},
	})
}

func TestListOffsetsResponse(t *testing.T) {
	prototest.TestResponse(t, v1, &listoffsets.Response{
		Topics: []listoffsets.ResponseTopic{
			{
				Topic: "topic-1",
				Partitions: []listoffsets.ResponsePartition{
					{
						Partition: 0,
						ErrorCode: 0,
						Timestamp: 1e9,
						Offset:    1234567890,
					},
				},
			},
		},
	})

	prototest.TestResponse(t, v4, &listoffsets.Response{
		ThrottleTimeMs: 1234,
		Topics: []listoffsets.ResponseTopic{
			{
				Topic: "topic-1",
				Partitions: []listoffsets.ResponsePartition{
					{
						Partition:   0,
						ErrorCode:   0,
						Timestamp:   1e9,
						Offset:      1234567890,
						LeaderEpoch: 10,
					},
				},
			},
			{
				Topic: "topic-2",
				Partitions: []listoffsets.ResponsePartition{
					{
						Partition:   0,
						ErrorCode:   0,
						Timestamp:   1e9,
						Offset:      1234567890,
						LeaderEpoch: 10,
					},
					{
						Partition: 1,
						ErrorCode: 2,
					},
				},
			},
		},
	})
}

func TestListOffsetsMergePartialFailure(t *testing.T) {
	// Ask for both ends of the same partition. Only the first-offset request fails.
	req := &listoffsets.Request{Topics: []listoffsets.RequestTopic{{
		Topic: "events",
		Partitions: []listoffsets.RequestPartition{
			{Partition: 4, Timestamp: -2},
			{Partition: 4, Timestamp: -1},
		},
	}}}
	requests, merger, err := req.Split(protocol.Cluster{})
	require.NoError(t, err)

	last := &listoffsets.Response{Topics: []listoffsets.ResponseTopic{{
		Topic:      "events",
		Partitions: []listoffsets.ResponsePartition{{Partition: 4, Timestamp: -1, Offset: 73}},
	}}}
	merged, err := merger.Merge(requests, []interface{}{io.ErrUnexpectedEOF, last})
	require.NoError(t, err)

	topics := merged.(*listoffsets.Response).Topics
	require.Len(t, topics, 1)
	require.ElementsMatch(t, []listoffsets.ResponsePartition{
		{Partition: 4, Timestamp: -2, ErrorCode: -1, Offset: -1, LeaderEpoch: -1},
		{Partition: 4, Timestamp: -1, Offset: 73},
	}, topics[0].Partitions)
}
