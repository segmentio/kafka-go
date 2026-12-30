package kafka

import (
	"fmt"
	"reflect"
	"strconv"
	"testing"
)

func TestGroupAssignmentPartitionOrder(t *testing.T) {
	members := []GroupMember{
		{ID: "c", Topics: []string{"events"}},
		{ID: "a", Topics: []string{"events"}},
		{ID: "d", Topics: []string{"missing"}},
		// Repeated subscriptions must append to the existing assignment.
		{ID: "b", Topics: []string{"events", "audit", "audit"}},
	}
	partitions := []Partition{
		{Topic: "events", ID: 91},
		{Topic: "audit", ID: 2},
		{Topic: "events", ID: 7},
		{Topic: "unused", ID: 1},
		{Topic: "events", ID: 62},
		{Topic: "events", ID: 4},
		{Topic: "audit", ID: 8},
		{Topic: "events", ID: 21},
		{Topic: "audit", ID: 3},
	}
	for _, test := range []struct {
		balancer GroupBalancer
		want     GroupMemberAssignments
	}{
		{RangeGroupBalancer{}, GroupMemberAssignments{
			"a": {"events": {91}},
			"b": {"events": {7, 62}, "audit": {2, 8, 3}},
			"c": {"events": {4, 21}},
			"d": {},
		}},
		{RoundRobinGroupBalancer{}, GroupMemberAssignments{
			"a": {"events": {91, 4}},
			"b": {"events": {7, 21}, "audit": {2, 3, 8}},
			"c": {"events": {62}},
			"d": {},
		}},
	} {
		t.Run(test.balancer.ProtocolName(), func(t *testing.T) {
			got := test.balancer.AssignGroups(members, partitions)
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("got %v, want %v", got, test.want)
			}
		})
	}
}

func BenchmarkAssignGroups(b *testing.B) {
	for _, size := range []struct {
		topics, perTopic, members int
	}{
		{1, 12, 3},
		{1, 8192, 256},
		{128, 32, 8},
	} {
		topics := make([]string, size.topics)
		var partitions []Partition
		for i := range topics {
			topics[i] = "topic-" + strconv.Itoa(i)
			for id := 0; id < size.perTopic; id++ {
				partitions = append(partitions, Partition{Topic: topics[i], ID: id})
			}
		}
		members := make([]GroupMember, size.members)
		for i := range members {
			members[i] = GroupMember{ID: strconv.Itoa(i), Topics: topics}
		}
		for _, balancer := range []GroupBalancer{RangeGroupBalancer{}, RoundRobinGroupBalancer{}} {
			name := fmt.Sprintf("%s/topics=%d/partitions=%d/members=%d", balancer.ProtocolName(), size.topics, size.perTopic, size.members)
			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					balancer.AssignGroups(members, partitions)
				}
			})
		}
	}
}
