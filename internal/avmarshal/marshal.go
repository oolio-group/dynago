// Package avmarshal wraps attributevalue marshalling for the items and cursor
// keys that dynago marshals.
package avmarshal

import (
	"reflect"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// MarshalMap converts in to a DynamoDB attribute map.
//
// It behaves like attributevalue.MarshalMap, except when in itself is a
// pointer to an interface value, such as &item where item is declared as any.
// Since v1.21.12 attributevalue encodes that as an empty map and returns no
// error, which would make a write store an item holding only its keys.
// MarshalMap passes the value held by the interface instead, as attributevalue
// did before.
//
// Only in itself is unwrapped. A pointer to an interface nested inside in (a
// struct field, map value or slice element whose type is *any or a pointer to
// another interface type) is still omitted by attributevalue v1.21.12 and
// later.
func MarshalMap(in interface{}) (map[string]types.AttributeValue, error) {
	return attributevalue.MarshalMap(unwrapInterfacePointer(in))
}

// unwrapInterfacePointer follows a chain of non-nil pointers. If the chain
// ends at an interface value, it returns the value that interface holds and
// repeats from there. Any other input is returned unchanged, so pointers to
// concrete types keep reaching attributevalue as they are.
func unwrapInterfacePointer(in interface{}) interface{} {
	v := reflect.ValueOf(in)
	for {
		end := v
		for end.Kind() == reflect.Pointer && !end.IsNil() {
			end = end.Elem()
		}
		if end.Kind() != reflect.Interface {
			break
		}
		// Elem of a nil interface is the zero Value, which ends the loop.
		v = end.Elem()
	}
	if !v.IsValid() {
		return nil
	}
	return v.Interface()
}
