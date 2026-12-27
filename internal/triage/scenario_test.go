package triage_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/patrk/kubectl-flink/internal/kube/kubetest"
	"github.com/patrk/kubectl-flink/internal/model"
	"github.com/patrk/kubectl-flink/internal/triage"
	"github.com/patrk/kubectl-flink/internal/triage/triagetest"
)

// scenario collects a captured scenario's evidence the way why does, at the time of the capture.
func scenario(t *testing.T, dir string) *triage.Evidence {
	t.Helper()
	return triagetest.Load(t, dir).Evidence()
}

func jobOf(t *testing.T, fd map[string]any) model.Job { return triagetest.JobOf(t, fd) }

func judge(t *testing.T, ev *triage.Evidence) *triage.Verdict {
	t.Helper()
	v, err := triage.Judge(ev, triage.Signals(ev), triage.DefaultRules())
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func ids(v *triage.Verdict) string {
	out := make([]string, 0, len(v.Findings))
	for i := range v.Findings {
		out = append(out, v.Findings[i].ID)
	}
	return strings.Join(out, ",")
}

// TestScenarioVerdicts is M2's done criterion on captured failures: why names the induced cause first, on every
// captured Flink version.
func TestScenarioVerdicts(t *testing.T) {
	// Health is what ls shows and runs on timers, so failures captured within the grace period are still
	// PROGRESSING; the rules already name them.
	want := map[string]struct {
		first  string
		health model.Health
	}{
		"bad-image":          {"image-pull", model.Progressing},
		"missing-jar":        {"jar-missing", model.Progressing},
		"missing-secret":     {"mount-failed", model.Progressing},
		"unschedulable":      {"unschedulable", model.Progressing},
		"bad-memory":         {"memory-config", model.Progressing},
		"tm-lost":            {"taskmanager-lost", model.OK},
		"suspended":          {"", model.Suspended},
		"unreachable":        {"dependency-unreachable", model.Failed},
		"restart-loop":       {"dependency-unreachable", model.Degraded},
		"restart-bot":        {"external-restart", model.OK},
		"ha":                 {"", model.OK},
		"checkpoint-storage": {"checkpoint-storage-unwritable", model.Progressing},
		"snapshots":          {"", model.OK},
		"savepoint-failing":  {"savepoint-dir-missing", model.OK},
		"snapshot-ignored":   {"snapshots-ignored", model.OK},
		// Session jobs on one cluster: session-ok runs beside the others' failures in the shared JobManager log.
		"session-ok":                 {"", model.OK},
		"session-unreachable":        {"dependency-unreachable", model.Failed},
		"session-checkpoint-storage": {"checkpoint-storage-unwritable", model.Failed},
		"session-bad-jar":            {"jar-fetch-failed", model.Progressing},
		"session-no-cluster":         {"session-cluster-missing", model.Progressing},
	}
	dirs, _ := filepath.Glob("../../testdata/fixtures/scenarios-*/*")
	if len(dirs) < 2*len(want) {
		t.Fatalf("found %d scenario fixtures, want %d", len(dirs), 2*len(want))
	}
	for _, dir := range dirs {
		name := filepath.Base(dir)
		w, ok := want[name]
		if !ok {
			t.Errorf("no expectation for scenario %s", dir)
			continue
		}
		ev := scenario(t, dir)
		v := judge(t, ev)
		first := ""
		if len(v.Findings) > 0 {
			first = v.Findings[0].ID
		}
		if first != w.first {
			t.Errorf("%s: findings %s, want %s first; signals %+v", dir, ids(v), w.first, triage.Signals(ev))
		}
		if v.Health != w.health {
			t.Errorf("%s: health %s, want %s; %+v", dir, v.Health, w.health, ev.Health.Findings)
		}
	}
}

// A JobManager that crashed and waits out its back-off is terminated, not waiting: kubelet reports
// CrashLoopBackOff only from about the fifth restart. Its log, with the cause, is then the current one, and the
// previous container's log is gone; why must read it.
func TestScenarioCrashedJobManagerBetweenRestarts(t *testing.T) {
	s := triagetest.Load(t, "../../testdata/fixtures/scenarios-operator-1.16.1-flink-2.2/checkpoint-storage")
	pod := kubetest.ReadFixture(t, filepath.Join(s.Dir, "pods.json"))
	cs := pod["status"].(map[string]any)["containerStatuses"].([]any)[0].(map[string]any)
	cs["restartCount"] = 1
	cs["state"] = map[string]any{"terminated": map[string]any{"reason": "Error", "exitCode": 2}}
	s.API.Put("pods", pod)
	key := "default/" + pod["metadata"].(map[string]any)["name"].(string)
	s.API.Set(func() {
		s.API.Logs = map[string]string{key: s.API.Logs[key+":previous"]}
	})
	if v := judge(t, s.Evidence()); len(v.Findings) == 0 || v.Findings[0].ID != "checkpoint-storage-unwritable" {
		t.Errorf("findings %s, want checkpoint-storage-unwritable first", ids(v))
	}
}
