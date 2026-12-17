package bootstrap

import "testing"

func TestTheRelayGoesThroughTenantsOnTheJobsRole(t *testing.T) {
	w, err := ParseWorkers([]string{"relay"})
	if err != nil || !w.Relay || !w.goesThroughTenants() {
		t.Fatalf("workers = %+v, %v", w, err)
	}
	if _, err = ParseWorkers([]string{"relay", "publish"}); err == nil {
		t.Fatal("an unknown worker was accepted")
	}
}
