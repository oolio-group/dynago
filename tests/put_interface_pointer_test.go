package tests

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/oolio-group/dynago"
)

// An item passed as a pointer to an interface value, for example &item where
// item is declared as any, must be stored with all of its attributes.
//
// attributevalue v1.21.12 and later encode such a pointer as an empty map
// without returning an error, so without the unwrapping in dynago the write
// succeeds and stores an item that holds only its keys.
func TestWritePointerToInterface(t *testing.T) {
	table := prepareTable(t)
	ctx := context.Background()

	items := []struct {
		title string
		item  any
	}{
		{title: "struct pointer", item: &Record{ID: "1"}},
		{title: "struct value", item: Record{ID: "1"}},
		{title: "map", item: map[string]any{"ID": "1"}},
	}
	writers := []struct {
		title string
		write func(pk, sk string, item *any) error
	}{
		{
			title: "PutItem",
			write: func(pk, sk string, item *any) error {
				return table.PutItem(ctx, dynago.StringValue(pk), dynago.StringValue(sk), item)
			},
		},
		{
			title: "TransactPutItems",
			write: func(pk, sk string, item *any) error {
				return table.TransactPutItems(ctx, []*dynago.TransactPutItemsInput{{
					PartitionKeyValue: dynago.StringValue(pk),
					SortKeyValue:      dynago.StringValue(sk),
					Item:              item,
				}})
			},
		},
		{
			title: "BatchPutItems",
			write: func(pk, sk string, item *any) error {
				return table.BatchPutItems(ctx, []dynago.BatchPutItemsInput{{
					PartitionKeyValue: dynago.StringValue(pk),
					SortKeyValue:      dynago.StringValue(sk),
					Item:              item,
				}})
			},
		},
		{
			title: "TransactItems WithPutItem",
			write: func(pk, sk string, item *any) error {
				return table.TransactItems(ctx, []types.TransactWriteItem{table.WithPutItem(pk, sk, item)}...)
			},
		},
	}

	for _, w := range writers {
		for _, it := range items {
			t.Run(w.title+"/"+it.title, func(t *testing.T) {
				pk, sk := w.title, it.title
				item := it.item
				if err := w.write(pk, sk, &item); err != nil {
					t.Fatalf("unexpected write error %s", err)
				}

				var out Record
				err, found := table.GetItem(ctx, dynago.StringValue(pk), dynago.StringValue(sk), &out)
				if err != nil {
					t.Fatalf("unexpected read error %s", err)
				}
				if !found {
					t.Fatalf("expected to find item with pk %s and sk %s", pk, sk)
				}
				if out.ID != "1" {
					t.Errorf("expected stored item to keep its attributes (ID \"1\"); got %+v", out)
				}
			})
		}
	}
}
