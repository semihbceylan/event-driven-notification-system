package config

import "testing"

func TestParsePriorityWeights(t *testing.T) {
	tests := []struct {
		in      string
		want    [3]int
		wantErr bool
	}{
		{in: "70,20,10", want: [3]int{70, 20, 10}},
		{in: " 7, 2 ,1 ", want: [3]int{7, 2, 1}},
		{in: "100,0,0", want: [3]int{100, 0, 0}},
		{in: "0,50,50", wantErr: true}, // high would have no share
		{in: "70,20", wantErr: true},
		{in: "70,20,10,5", wantErr: true},
		{in: "70,-20,10", wantErr: true},
		{in: "70,x,10", wantErr: true},
	}
	for _, tc := range tests {
		got, err := ParsePriorityWeights(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("ParsePriorityWeights(%q) error = %v, wantErr %v", tc.in, err, tc.wantErr)
			continue
		}
		if !tc.wantErr && got != tc.want {
			t.Errorf("ParsePriorityWeights(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}
