// Package triage explains why a job is unhealthy: it collects evidence from the operator, Kubernetes and the
// JobManager, reduces it to signals, and matches the signals against rules to give a verdict. The evidence is
// the product; rules only name the patterns they know, and a job no rule matches still gets its evidence.
package triage

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	"github.com/patrk/kubectl-flink/internal/flink"
	"github.com/patrk/kubectl-flink/internal/kube"
	"github.com/patrk/kubectl-flink/internal/model"
)

// Layer is where a piece of evidence or a finding comes from, in the order why prints them.
type Layer string

// Layers.
const (
	Operator    Layer = "operator"
	Kubernetes  Layer = "kubernetes"
	Runtime     Layer = "runtime"
	Performance Layer = "performance"
	HA          Layer = "ha"
)

// Layers in print order.
var Layers = []Layer{Operator, Kubernetes, Runtime, Performance, HA}

// Gap is evidence that could not be collected, and why; it is shown, never hidden.
type Gap struct {
	Layer Layer  `json:"layer"`
	What  string `json:"what"`
	Why   string `json:"why"`
}

// LogLine is one line of a JobManager log that looks like a problem: an error, an exception or its cause.
type LogLine struct {
	Pod      string `json:"pod"`
	Previous bool   `json:"previous,omitempty"`
	Text     string `json:"text"`
}

// REST is what the JobManager reported.
type REST struct {
	FlinkVersion string              `json:"flinkVersion,omitempty"`
	Jobs         []flink.JobOverview `json:"jobs,omitempty"`
	Job          *flink.Job          `json:"job,omitempty"`
	Exceptions   []flink.Exception   `json:"exceptions,omitempty"`
	// ExceptionsTruncated is true when the JobManager has more failures than were read.
	ExceptionsTruncated bool                    `json:"exceptionsTruncated,omitempty"`
	Checkpoints         *flink.Checkpoints      `json:"checkpoints,omitempty"`
	CheckpointConfig    *flink.CheckpointConfig `json:"checkpointConfig,omitempty"`
	metrics             []VertexMetrics
}

// Evidence is everything collected about one job.
type Evidence struct {
	Job    *model.Job       `json:"-"`
	Health model.Assessment `json:"health"`
	Pods   []kube.Pod       `json:"-"`
	Events []kube.Event     `json:"-"`
	Logs   []LogLine        `json:"logLines,omitempty"`
	REST   *REST            `json:"rest,omitempty"`
	// Metrics are the per-vertex metrics of a running job.
	Metrics []VertexMetrics `json:"metrics,omitempty"`
	// HA is nil when HA is not configured or could not be read.
	HA           *HAState `json:"ha,omitempty"`
	HAConfigured bool     `json:"haConfigured"`
	// ClusterMissing names the session cluster of a session job when no FlinkDeployment has that name.
	ClusterMissing string `json:"clusterMissing,omitempty"`
	// Snapshots are the job\'s FlinkStateSnapshots, newest first.
	Snapshots []kube.FlinkStateSnapshot `json:"-"`
	Gaps      []Gap                     `json:"notCollected,omitempty"`
	Now       time.Time                 `json:"-"`
}

// Timeout bounds the whole collection, so that why answers even when part of the cluster does not.
const Timeout = 20 * time.Second

// logTail is how many lines of each JobManager log are read.
const logTail = 300

// problemLine selects the log lines kept as evidence.
var problemLine = regexp.MustCompile(`\b(ERROR|FATAL)\b|Exception|^Caused by:|\bError:|OutOfMemory`)

// Source is where Collect reads from. REST is nil when the JobManager is not to be asked. ForceREST asks it
// whatever the resource says about the JobManager, for a REST URL the user gave.
type Source struct {
	Kube      *kube.Client
	REST      flink.Access
	ForceREST bool
}

// Collect gathers the evidence for job at now. It never fails: what cannot be collected becomes a Gap.
func Collect(ctx context.Context, src Source, job *model.Job, now time.Time, th model.Thresholds) *Evidence {
	ctx, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	ev := &Evidence{Job: job, Now: now}
	var mu sync.Mutex
	gap := func(layer Layer, what string, err error) {
		mu.Lock()
		defer mu.Unlock()
		ev.Gaps = append(ev.Gaps, Gap{Layer: layer, What: what, Why: err.Error()})
	}

	cluster := job.Name
	if job.Kind == model.KindSessionJob {
		cluster = job.DeploymentName
	}
	pods, err := src.Kube.List(ctx, kube.Pods, job.Namespace, kube.FlinkPodSelector+","+kube.LabelApp+"="+cluster)
	if err != nil {
		gap(Kubernetes, "pods", err)
	} else {
		ev.Pods = pods.(*kube.PodList).Items
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		uids := make([]types.UID, 0, 1+len(ev.Pods))
		uids = append(uids, types.UID(job.UID))
		for i := range ev.Pods {
			uids = append(uids, ev.Pods[i].UID)
		}
		events, err := src.Kube.EventsFor(ctx, job.Namespace, uids)
		if err != nil {
			gap(Kubernetes, "events", err)
		}
		ev.Events = events
	})
	wg.Go(func() {
		snaps, err := JobSnapshots(ctx, src.Kube, job)
		switch {
		case apierrors.IsNotFound(err):
			// The CRD is not installed: an older operator, or snapshots turned off.
		case err != nil:
			gap(Runtime, "FlinkStateSnapshots", err)
		}
		ev.Snapshots = snaps
	})
	wg.Go(func() {
		lines, errs := collectLogs(ctx, src.Kube, job.Namespace, ev.Pods)
		if job.Kind == model.KindSessionJob {
			lines = ownLines(lines, job.JobID)
		}
		ev.Logs = lines
		for _, err := range errs {
			gap(Kubernetes, "JobManager log", err)
		}
	})
	wg.Go(func() {
		r, metricsErr, err := collectREST(ctx, src.REST, src.ForceREST, job, cluster)
		if err != nil {
			gap(Runtime, "JobManager REST API", err)
		}
		if metricsErr != nil {
			gap(Performance, "vertex metrics", metricsErr)
		}
		ev.REST = r
		if r != nil {
			ev.Metrics = r.metrics
		}
	})
	// A session job runs on its session cluster, whose configuration says whether HA is on.
	haJob := job
	if job.Kind == model.KindSessionJob {
		obj, err := src.Kube.Get(ctx, kube.Deployments, job.Namespace, cluster)
		switch {
		case apierrors.IsNotFound(err):
			ev.ClusterMissing = cluster
		case err != nil:
			gap(HA, "session cluster "+cluster, err)
		default:
			fd := model.FromDeployment(job.Context, obj.(*kube.FlinkDeployment))
			haJob = &fd
		}
	}
	ev.HAConfigured = HAEnabled(haJob)
	if ev.HAConfigured {
		wg.Go(func() {
			st, err := collectHA(ctx, src.Kube, job.Namespace, cluster)
			if err != nil {
				gap(HA, "HA ConfigMaps", err)
			}
			ev.HA = st
		})
	}
	wg.Wait()

	// Health with the pods and events just read, the same derivation as ls.
	jobs := []model.Job{*job}
	model.AttachPods(jobs, model.SummarisePods(ev.Pods), func(string) bool { return pods != nil })
	var failures []kube.Event
	for i := range ev.Events {
		if e := &ev.Events[i]; e.JobException() {
			failures = append(failures, *e)
		}
	}
	model.AttachFailures(jobs, failures)
	ev.Job = &jobs[0]
	ev.Health = model.Assess(ev.Job, now, th)
	return ev
}

// ownLines keeps the log lines that name the job id. A session cluster's JobManager logs for all of its jobs, so
// a line that names no job may be about a neighbour: a job whose checkpoint storage is unwritable would otherwise
// mark every job on the cluster as failing. What fails the cluster itself shows in its pods and the operator.
func ownLines(lines []LogLine, jobID string) []LogLine {
	if jobID == "" {
		return nil
	}
	return slices.DeleteFunc(lines, func(l LogLine) bool { return !strings.Contains(l.Text, jobID) })
}

// collectLogs reads the problem lines of every JobManager container's log, and of its previous container when
// it has restarted, which is where a crash at startup explains itself. A container that crashed and waits out its
// back-off is terminated, not waiting: kubelet reports CrashLoopBackOff only from about the fifth restart. Its own
// log then holds the crash, and the one before it is usually gone.
func collectLogs(ctx context.Context, kc *kube.Client, namespace string, pods []kube.Pod) (lines []LogLine, errs []error) {
	for i := range pods {
		p := &pods[i]
		if p.Labels[kube.LabelComponent] != kube.ComponentJM {
			continue
		}
		var readPrevious, readCurrent bool
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name == kube.MainContainer {
				crashed := cs.State.Terminated != nil
				readPrevious = cs.RestartCount > 0 && !crashed
				readCurrent = cs.State.Running != nil || crashed
			}
		}
		read := func(previous bool) {
			rc, err := kc.Logs(ctx, namespace, p.Name, kube.LogOptions{Container: kube.MainContainer, Previous: previous, TailLines: logTail})
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", p.Name, err))
				return
			}
			defer rc.Close()
			sc := bufio.NewScanner(rc)
			sc.Buffer(make([]byte, 64<<10), 1<<20)
			for sc.Scan() {
				if t := strings.TrimSpace(sc.Text()); problemLine.MatchString(t) {
					lines = append(lines, LogLine{Pod: p.Name, Previous: previous, Text: t})
				}
			}
		}
		if readPrevious {
			read(true)
		}
		if readCurrent {
			read(false)
		}
	}
	return lines, errs
}

// errNotAsked explains why REST was not called; it is shown as a gap.
var errNotAsked = errors.New("not asked")

// collectREST reads the JobManager; the second error is the performance layer's, which fails on its own.
// askREST says why the JobManager is not asked, nil when it is.
func askREST(access flink.Access, force bool, job *model.Job) error {
	switch {
	case access == nil:
		return fmt.Errorf("%w: no access to the JobManager", errNotAsked)
	case !force && job.Kind == model.KindDeployment && job.JMStatus != "READY":
		return fmt.Errorf("%w: the JobManager is %s", errNotAsked, cmp.Or(job.JMStatus, "UNKNOWN"))
	case job.JobID == "":
		return fmt.Errorf("%w: the job has no ID in its status", errNotAsked)
	}
	return nil
}

func collectREST(ctx context.Context, access flink.Access, force bool, job *model.Job, cluster string) (*REST, error, error) {
	if err := askREST(access, force, job); err != nil {
		return nil, nil, err
	}
	r := &REST{}
	var metricsErr error
	err := access.Do(ctx, job.Namespace, cluster, func(c *flink.Client) error {
		cfg, err := c.Config(ctx)
		if err != nil {
			return err
		}
		r.FlinkVersion = cfg.FlinkVersion
		if r.Jobs, err = c.Jobs(ctx); err != nil {
			return err
		}
		if r.Job, err = c.Job(ctx, job.JobID); err != nil {
			return err
		}
		ex, err := c.Exceptions(ctx, job.JobID, 10)
		if err != nil {
			return err
		}
		r.Exceptions, r.ExceptionsTruncated = ex.History.Entries, ex.History.Truncated
		if r.Checkpoints, err = c.Checkpoints(ctx, job.JobID); err != nil {
			return err
		}
		if r.CheckpointConfig, err = c.CheckpointConfig(ctx, job.JobID); flink.IsNotFound(err) {
			r.CheckpointConfig, err = nil, nil
		}
		if err != nil {
			return err
		}
		r.metrics, metricsErr = collectMetrics(ctx, c, r.Job)
		return nil
	})
	return r, metricsErr, err
}

// CollectGraph reads only what the job graph needs: the job's vertices and their metrics. What cannot be read
// becomes a Gap, as in Collect.
func CollectGraph(ctx context.Context, src Source, job *model.Job, now time.Time) *Evidence {
	ctx, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	ev := &Evidence{Job: job, Now: now}
	if err := askREST(src.REST, src.ForceREST, job); err != nil {
		ev.Gaps = append(ev.Gaps, Gap{Layer: Runtime, What: "JobManager REST API", Why: err.Error()})
		return ev
	}
	cluster := job.Name
	if job.Kind == model.KindSessionJob {
		cluster = job.DeploymentName
	}
	r := &REST{}
	var metricsErr error
	err := src.REST.Do(ctx, job.Namespace, cluster, func(c *flink.Client) error {
		var err error
		if r.Job, err = c.Job(ctx, job.JobID); err != nil {
			return err
		}
		r.metrics, metricsErr = collectMetrics(ctx, c, r.Job)
		return nil
	})
	if err != nil {
		ev.Gaps = append(ev.Gaps, Gap{Layer: Runtime, What: "JobManager REST API", Why: err.Error()})
		return ev
	}
	if metricsErr != nil {
		ev.Gaps = append(ev.Gaps, Gap{Layer: Performance, What: "vertex metrics", Why: metricsErr.Error()})
	}
	ev.REST, ev.Metrics = r, r.metrics
	return ev
}
