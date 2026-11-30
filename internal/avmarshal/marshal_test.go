package avmarshal_test

import (
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/oolio-group/dynago/internal/avmarshal"
)

type record struct {
	ID    string
	Count int
}

// pointerMarshaler only implements attributevalue.Marshaler on its pointer.
type pointerMarshaler struct{}

func (*pointerMarshaler) MarshalDynamoDBAttributeValue() (types.AttributeValue, error) {
	return &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
		"custom": &types.AttributeValueMemberBOOL{Value: true},
	}}, nil
}

func TestMarshalMap(t *testing.T) {
	want := map[string]types.AttributeValue{
		"ID":    &types.AttributeValueMemberS{Value: "a"},
		"Count": &types.AttributeValueMemberN{Value: "1"},
	}
	empty := map[string]types.AttributeValue{}

	rec := &record{ID: "a", Count: 1}
	var holdsPointer any = &record{ID: "a", Count: 1}
	var holdsValue any = record{ID: "a", Count: 1}
	var holdsMap any = map[string]any{"ID": "a", "Count": 1}
	var holdsInterfacePointer any = &holdsPointer
	pointerToInterfacePointer := &holdsPointer
	var nilInterface any
	var holdsTypedNil any = (*record)(nil)

	cases := []struct {
		title    string
		in       any
		expected map[string]types.AttributeValue
	}{
		{title: "struct value", in: record{ID: "a", Count: 1}, expected: want},
		{title: "struct pointer", in: rec, expected: want},
		{title: "pointer to struct pointer", in: &rec, expected: want},
		{title: "map", in: map[string]any{"ID": "a", "Count": 1}, expected: want},
		{title: "pointer to interface holding struct pointer", in: &holdsPointer, expected: want},
		{title: "pointer to interface holding struct value", in: &holdsValue, expected: want},
		{title: "pointer to interface holding map", in: &holdsMap, expected: want},
		{title: "pointer to interface holding pointer to interface", in: &holdsInterfacePointer, expected: want},
		{title: "pointer to pointer to interface", in: &pointerToInterfacePointer, expected: want},
		{title: "nil", in: nil, expected: empty},
		{title: "nil struct pointer", in: (*record)(nil), expected: empty},
		{title: "nil pointer to interface", in: (*any)(nil), expected: empty},
		{title: "pointer to nil interface", in: &nilInterface, expected: empty},
		{title: "pointer to interface holding nil struct pointer", in: &holdsTypedNil, expected: empty},
	}

	for _, tc := range cases {
		t.Run(tc.title, func(t *testing.T) {
			got, err := avmarshal.MarshalMap(tc.in)
			if err != nil {
				t.Fatalf("unexpected error %s", err)
			}
			if !reflect.DeepEqual(got, tc.expected) {
				t.Errorf("expected %v got %v", tc.expected, got)
			}
		})
	}
}

// Inputs that do not involve a pointer to an interface must reach
// attributevalue unchanged, so the result is the same as calling it directly.
func TestMarshalMapMatchesAttributeValue(t *testing.T) {
	rec := &record{ID: "a", Count: 1}
	cases := []struct {
		title string
		in    any
	}{
		{title: "struct value", in: record{ID: "a", Count: 1}},
		{title: "struct pointer", in: rec},
		{title: "pointer to struct pointer", in: &rec},
		{title: "map", in: map[string]any{"ID": "a"}},
		{title: "pointer receiver marshaler", in: &pointerMarshaler{}},
		{title: "nil", in: nil},
		{title: "nil struct pointer", in: (*record)(nil)},
	}

	for _, tc := range cases {
		t.Run(tc.title, func(t *testing.T) {
			expected, expectedErr := attributevalue.MarshalMap(tc.in)
			got, err := avmarshal.MarshalMap(tc.in)
			if (err == nil) != (expectedErr == nil) {
				t.Fatalf("expected error %v got %v", expectedErr, err)
			}
			if !reflect.DeepEqual(got, expected) {
				t.Errorf("expected %v got %v", expected, got)
			}
		})
	}
}
