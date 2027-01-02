package describeconfigs

import (
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"

	"github.com/segmentio/kafka-go/protocol"
	"github.com/stretchr/testify/require"
)

func TestResponse_Merge(t *testing.T) {
	t.Run("happy path", func(t *testing.T) {
		r := &Response{}

		r1 := &Response{
			Resources: []ResponseResource{
				{ResourceName: "r1"},
			},
		}
		r2 := &Response{
			Resources: []ResponseResource{
				{ResourceName: "r2"},
			},
		}

		got, err := r.Merge([]protocol.Message{&Request{}}, []interface{}{r1, r2})
		if err != nil {
			t.Fatal(err)
		}

		want := &Response{
			Resources: []ResponseResource{
				{ResourceName: "r1"},
				{ResourceName: "r2"},
			},
		}

		if !reflect.DeepEqual(want, got) {
			t.Fatalf("wanted response: \n%+v, got \n%+v", want, got)
		}
	})

	t.Run("with errors", func(t *testing.T) {
		r := &Response{}

		r1 := &Response{
			Resources: []ResponseResource{
				{ResourceName: "r1"},
			},
		}

		_, err := r.Merge([]protocol.Message{&Request{}}, []interface{}{r1, io.EOF})
		if !errors.Is(err, io.EOF) {
			t.Fatalf("wanted err io.EOF, got %v", err)
		}
	})

	t.Run("panic with unexpected type", func(t *testing.T) {
		defer func() {
			msg := recover()
			require.Equal(t, "BUG: result must be a message or an error but not string", fmt.Sprintf("%s", msg))
		}()
		r := &Response{}

		r1 := &Response{
			Resources: []ResponseResource{
				{ResourceName: "r1"},
			},
		}

		_, _ = r.Merge([]protocol.Message{&Request{}}, []interface{}{r1, "how did a string got here"})
		t.Fatal("did not panic")
	})
}

func TestRequest_Split(t *testing.T) {
	broker1 := RequestResource{
		ResourceType: resourceTypeBroker,
		ResourceName: "1",
		ConfigNames:  []string{"log.retention.hours"},
	}
	broker2 := RequestResource{
		ResourceType: resourceTypeBroker,
		ResourceName: "2",
		ConfigNames:  []string{"num.partitions"},
	}
	topic1 := RequestResource{
		ResourceType: 2,
		ResourceName: "topic-a",
		ConfigNames:  []string{"cleanup.policy"},
	}
	topic2 := RequestResource{
		ResourceType: 2,
		ResourceName: "topic-b",
	}

	tests := []struct {
		name                 string
		includeSynonyms      bool
		includeDocumentation bool
	}{
		{
			name:                 "both flags disabled",
			includeSynonyms:      false,
			includeDocumentation: false,
		},
		{
			name:                 "include synonyms only",
			includeSynonyms:      true,
			includeDocumentation: false,
		},
		{
			name:                 "include documentation only",
			includeSynonyms:      false,
			includeDocumentation: true,
		},
		{
			name:                 "both flags enabled",
			includeSynonyms:      true,
			includeDocumentation: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &Request{
				Resources:            []RequestResource{broker1, topic1, broker2, topic2},
				IncludeSynonyms:      tc.includeSynonyms,
				IncludeDocumentation: tc.includeDocumentation,
			}

			got, merger, err := req.Split(protocol.Cluster{})
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := merger.(*Response); !ok {
				t.Fatalf("wanted *Response merger, got %T", merger)
			}

			want := []protocol.Message{
				&Request{
					Resources:            []RequestResource{broker1},
					IncludeSynonyms:      tc.includeSynonyms,
					IncludeDocumentation: tc.includeDocumentation,
				},
				&Request{
					Resources:            []RequestResource{broker2},
					IncludeSynonyms:      tc.includeSynonyms,
					IncludeDocumentation: tc.includeDocumentation,
				},
				&Request{
					Resources:            []RequestResource{topic1, topic2},
					IncludeSynonyms:      tc.includeSynonyms,
					IncludeDocumentation: tc.includeDocumentation,
				},
			}

			require.Equal(t, want, got)
		})
	}
}
