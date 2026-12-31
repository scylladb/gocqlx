// Copyright (C) 2017 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package gocqlx

import (
	"reflect"
	"testing"

	"github.com/gocql/gocql"
)

type fullName struct {
	UDT
	First string
	Last  string
	Local string `db:"-"`
}

func TestUDTUnmarshalReusedDestination(t *testing.T) {
	text := gocql.NewNativeType(4, gocql.TypeVarchar)
	info := gocql.UDTTypeInfo{
		NativeType: gocql.NewNativeType(4, gocql.TypeUDT),
		Elements:   []gocql.UDTField{{Name: "first", Type: text}, {Name: "last", Type: text}},
	}
	data := []byte{0, 0, 0, 3, 'J', 'o', 'e', 0, 0, 0, 3, 'D', 'o', 'e'}

	for name, null := range map[string][]byte{"null": nil, "empty": {}} {
		t.Run(name, func(t *testing.T) {
			dest := fullName{Local: "kept"}
			wrapped := udtWrapValue(reflect.ValueOf(&dest), DefaultMapper, true)

			if err := gocql.Unmarshal(info, data, wrapped); err != nil {
				t.Fatal(err)
			}
			if want := (fullName{First: "Joe", Last: "Doe", Local: "kept"}); dest != want {
				t.Fatalf("got %+v, want %+v", dest, want)
			}

			if err := gocql.Unmarshal(info, null, wrapped); err != nil {
				t.Fatal(err)
			}
			if want := (fullName{Local: "kept"}); dest != want {
				t.Fatalf("got %+v, want %+v", dest, want)
			}
		})
	}
}
