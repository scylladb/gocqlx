// Copyright (C) 2017 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package qb

import (
	"bytes"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func TestTTL(t *testing.T) {
	if TTL(time.Second*86400) != 86400 {
		t.Fatal("wrong ttl")
	}
}

func TestTimestamp(t *testing.T) {
	if Timestamp(time.Unix(0, 0).Add(time.Microsecond*123456789)) != 123456789 {
		t.Fatal("wrong timestamp")
	}
}

func TestTimestampOutsideUnixNanoRange(t *testing.T) {
	table := []struct {
		Name string
		T    time.Time
		E    int64
	}{
		{"before 1678", time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC), -11676096000000000},
		{"after 2262", time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC), 10413792000000000},
		{"zero time", time.Time{}, -62135596800000000},
		{"just before the epoch", time.Unix(0, -1), -1},
		{"fraction before the epoch", time.Unix(0, -1500), -2},
		{"fraction after the epoch", time.Unix(0, 1999), 1},
	}

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			if got := Timestamp(test.T); got != test.E {
				t.Fatalf("Timestamp(%s) = %d, want %d", test.T, got, test.E)
			}
		})
	}
}

func TestUsing(t *testing.T) {
	table := []struct {
		B *using
		N []string
		S string
	}{
		// TTL
		{
			B: new(using).TTL(time.Second),
			S: "USING TTL 1 ",
		},
		// TTLNamed
		{
			B: new(using).TTLNamed("ttl"),
			S: "USING TTL ? ",
			N: []string{"ttl"},
		},
		// Timestamp
		{
			B: new(using).Timestamp(time.Date(2005, 5, 5, 0, 0, 0, 0, time.UTC)),
			S: "USING TIMESTAMP 1115251200000000 ",
		},
		// Timestamp just before the epoch
		{
			B: new(using).Timestamp(time.Unix(0, -1)),
			S: "USING TIMESTAMP -1 ",
		},
		// TimestampNamed
		{
			B: new(using).TimestampNamed("ts"),
			S: "USING TIMESTAMP ? ",
			N: []string{"ts"},
		},
		// Timeout
		{
			B: new(using).Timeout(time.Second),
			S: "USING TIMEOUT 1s ",
		},
		// Timeout faction
		{
			B: new(using).Timeout(time.Second + 100*time.Millisecond),
			S: "USING TIMEOUT 1s100ms ",
		},
		// TimeoutNamed
		{
			B: new(using).TimeoutNamed("to"),
			S: "USING TIMEOUT ? ",
			N: []string{"to"},
		},
		// TTL Timestamp
		{
			B: new(using).TTL(time.Second).Timestamp(time.Date(2005, 5, 5, 0, 0, 0, 0, time.UTC)),
			S: "USING TTL 1 AND TIMESTAMP 1115251200000000 ",
		},
		// TTL TimestampNamed
		{
			B: new(using).TTL(time.Second).TimestampNamed("ts"),
			S: "USING TTL 1 AND TIMESTAMP ? ",
			N: []string{"ts"},
		},
		// TTLNamed TimestampNamed
		{
			B: new(using).TTLNamed("ttl").TimestampNamed("ts"),
			S: "USING TTL ? AND TIMESTAMP ? ",
			N: []string{"ttl", "ts"},
		},
		// TTLNamed Timestamp
		{
			B: new(using).TTLNamed("ttl").Timestamp(time.Date(2005, 5, 5, 0, 0, 0, 0, time.UTC)),
			S: "USING TTL ? AND TIMESTAMP 1115251200000000 ",
			N: []string{"ttl"},
		},
		// TTL Timeout
		{
			B: new(using).TTL(time.Second).Timeout(time.Second),
			S: "USING TTL 1 AND TIMEOUT 1s ",
		},
		// TTL TimeoutNamed
		{
			B: new(using).TTL(time.Second).TimeoutNamed("to"),
			S: "USING TTL 1 AND TIMEOUT ? ",
			N: []string{"to"},
		},
		// TTL Timestamp Timeout
		{
			B: new(using).TTL(time.Second).Timestamp(time.Date(2005, 5, 5, 0, 0, 0, 0, time.UTC)).Timeout(time.Second),
			S: "USING TTL 1 AND TIMESTAMP 1115251200000000 AND TIMEOUT 1s ",
		},
		// TTL with no duration
		{
			B: new(using).TTL(0 * time.Second),
			S: "USING TTL 0 ",
		},
		{
			B: new(using).TTL(-1 * time.Second),
			S: "USING TTL 0 ",
		},
		{
			// TODO patch this maybe in the future
			B: new(using).TTL(-2 * time.Second),
			S: "USING TTL -2 ",
		},
		// TTL TTLNamed
		{
			B: new(using).TTL(time.Second).TTLNamed("ttl"),
			S: "USING TTL ? ",
			N: []string{"ttl"},
		},
		// TTLNamed TTL
		{
			B: new(using).TTLNamed("ttl").TTL(time.Second),
			S: "USING TTL 1 ",
		},
		// Timestamp TimestampNamed
		{
			B: new(using).Timestamp(time.Date(2005, 5, 5, 0, 0, 0, 0, time.UTC)).TimestampNamed("ts"),
			S: "USING TIMESTAMP ? ",
			N: []string{"ts"},
		},
		// TimestampNamed Timestamp
		{
			B: new(using).TimestampNamed("ts").Timestamp(time.Date(2005, 5, 5, 0, 0, 0, 0, time.UTC)),
			S: "USING TIMESTAMP 1115251200000000 ",
		},
		// ServiceLevel
		{
			B: new(using).ServiceLevel("foo"),
			S: "USING SERVICE LEVEL 'foo' ",
		},
		// ServiceLevel with additional Timeout
		{
			B: new(using).ServiceLevel("foo").Timeout(time.Second),
			S: "USING TIMEOUT 1s AND SERVICE LEVEL 'foo' ",
		},
		// ServiceLevel with a silly, but legal, name
		{
			B: new(using).ServiceLevel(`^&*^\!@#&($%^!';[](+`),
			S: `USING SERVICE LEVEL '^&*^\!@#&($%^!'';[](+' `,
		},
	}

	for _, test := range table {
		buf := bytes.NewBuffer(nil)
		names := test.B.writeCql(buf)
		stmt := buf.String()

		if diff := cmp.Diff(test.S, stmt); diff != "" {
			t.Error(diff)
		}
		if diff := cmp.Diff(test.N, names); diff != "" {
			t.Error(diff)
		}
	}
}
