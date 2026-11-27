package main

import (
	"net/http/httptest"
	"testing"
)

func TestDashboardRedirectTargetPreservesQuery(t *testing.T) {
	cases := []struct {
		target string
		want   string
	}{
		{"/", "/dashboard"},
		{"/?appliance=scrapper_alpha", "/dashboard?appliance=scrapper_alpha"},
		{"/?n=10&appliance=node-04", "/dashboard?n=10&appliance=node-04"},
	}
	for _, tc := range cases {
		r := httptest.NewRequest("GET", tc.target, nil)
		if got := dashboardRedirectTarget(r); got != tc.want {
			t.Errorf("dashboardRedirectTarget(%q) = %q, want %q", tc.target, got, tc.want)
		}
	}
}
