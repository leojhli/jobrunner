package executor

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"jobrunner/internal/job"
	"jobrunner/internal/store"
)

const ns = "jobs"

func newFake() (*Kubernetes, *fake.Clientset) {
	cs := fake.NewClientset()
	var uid atomic.Int64
	cs.PrependReactor("create", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		// The real API server assigns UIDs; the fake one does not.
		a.(k8stesting.CreateAction).GetObject().(*corev1.Pod).UID = types.UID(fmt.Sprint("uid-", uid.Add(1)))
		return false, nil, nil
	})
	return NewKubernetes(cs, ns, 5*time.Second, slog.New(slog.DiscardHandler)), cs
}

func newTask(id int64, attempt int) Task {
	spec := job.Spec{Image: "alpine", Command: []string{"true"}, TimeoutSeconds: 30}
	if err := spec.Normalize(); err != nil {
		panic(err)
	}
	return Task{Ref: store.Ref{JobID: id, Attempt: attempt}, Spec: spec}
}

func getPod(cs *fake.Clientset, name string) *corev1.Pod {
	p, err := cs.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	return p
}

func waitPod(t *testing.T, cs *fake.Clientset, name string, ok func(*corev1.Pod) bool) *corev1.Pod {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if p := getPod(cs, name); p != nil && ok(p) {
			return p
		}
	}
	t.Fatalf("pod %s never got there", name)
	return nil
}

// setState plays the kubelet.
func setState(t *testing.T, cs *fake.Clientset, p *corev1.Pod, phase corev1.PodPhase, state corev1.ContainerState) {
	t.Helper()
	p = p.DeepCopy()
	p.Status.Phase = phase
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: container, State: state}}
	if _, err := cs.CoreV1().Pods(ns).UpdateStatus(context.Background(), p, metav1.UpdateOptions{}); err != nil {
		t.Error(err)
	}
}

var isRunning = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}

func ended(code int32, reason string) corev1.ContainerState {
	return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Reason: reason}}
}

func runAsync(k *Kubernetes, ctx context.Context, tk Task) (chan Result, *bytes.Buffer) {
	out := &bytes.Buffer{}
	ch := make(chan Result, 1)
	go func() { ch <- k.Run(ctx, tk, out) }()
	return ch, out
}

func anyPod(*corev1.Pod) bool { return true }

func TestRunToCompletion(t *testing.T) {
	k, cs := newFake()
	res, out := runAsync(k, context.Background(), newTask(7, 1))
	setState(t, cs, waitPod(t, cs, "job-7", anyPod), corev1.PodRunning, isRunning)
	time.Sleep(50 * time.Millisecond)
	setState(t, cs, getPod(cs, "job-7"), corev1.PodSucceeded, ended(0, "Completed"))
	if r := <-res; r.Outcome != job.OutcomeSucceeded || *r.ExitCode != 0 {
		t.Errorf("result %+v", r)
	}
	if out.String() != "fake logs" {
		t.Errorf("output %q", out.String())
	}
	if getPod(cs, "job-7") != nil {
		t.Error("finished pod was not deleted")
	}
}

func TestNewAttemptWaitsForOldPodToDisappear(t *testing.T) {
	k, cs := newFake()
	old, err := k.create(context.Background(), newTask(7, 1))
	if err != nil {
		t.Fatal(err)
	}
	var gone atomic.Bool
	cs.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return !gone.Load(), nil, nil // accepted, but the container is still stopping
	})
	c, cancel := context.WithCancel(context.Background())
	defer cancel()
	res, _ := runAsync(k, c, newTask(7, 2))
	time.Sleep(600 * time.Millisecond)
	if p := getPod(cs, "job-7"); p == nil || p.UID != old.UID {
		t.Fatal("the new attempt started while the old pod still existed")
	}
	gone.Store(true)
	p := waitPod(t, cs, "job-7", func(p *corev1.Pod) bool { return p.UID != old.UID })
	if p.Labels[labelAttempt] != "2" {
		t.Errorf("attempt label %q", p.Labels[labelAttempt])
	}
	setState(t, cs, p, corev1.PodSucceeded, ended(0, ""))
	if r := <-res; r.Outcome != job.OutcomeSucceeded {
		t.Errorf("result %+v", r)
	}
}

// A worker that was frozen and wakes up late must not disturb its successor.
func TestStaleAttemptLeavesNewerPodAlone(t *testing.T) {
	k, cs := newFake()
	newer, err := k.create(context.Background(), newTask(7, 3))
	if err != nil {
		t.Fatal(err)
	}
	if r := k.Run(context.Background(), newTask(7, 2), &bytes.Buffer{}); r.Outcome != job.OutcomeInfraError {
		t.Errorf("result %+v", r)
	}
	if p := getPod(cs, "job-7"); p == nil || p.UID != newer.UID {
		t.Error("the newer attempt's pod was touched")
	}
}

func TestLostCreateReplyIsRecovered(t *testing.T) {
	k, _ := newFake()
	first, err := k.create(context.Background(), newTask(7, 1))
	if err != nil {
		t.Fatal(err)
	}
	again, err := k.create(context.Background(), newTask(7, 1))
	if err != nil || again.UID != first.UID {
		t.Errorf("got %v, %v; want the pod that already exists", again, err)
	}
}

func TestCancelAndTimeoutRemoveThePod(t *testing.T) {
	k, cs := newFake()
	c, cancel := context.WithCancel(context.Background())
	res, _ := runAsync(k, c, newTask(1, 1))
	setState(t, cs, waitPod(t, cs, "job-1", anyPod), corev1.PodRunning, isRunning)
	cancel()
	if r := <-res; r.Outcome != Interrupted {
		t.Errorf("cancel: %+v", r)
	}
	slow := newTask(2, 1)
	slow.Spec.TimeoutSeconds = 1
	res, _ = runAsync(k, context.Background(), slow)
	setState(t, cs, waitPod(t, cs, "job-2", anyPod), corev1.PodRunning, isRunning)
	if r := <-res; r.Outcome != job.OutcomeTimedOut {
		t.Errorf("timeout: %+v", r)
	}
	if getPod(cs, "job-1") != nil || getPod(cs, "job-2") != nil {
		t.Error("a stopped pod was left behind")
	}
}

func TestStartTimeoutIsNotTheJobsFault(t *testing.T) {
	k, cs := newFake()
	k.startTimeout = 100 * time.Millisecond
	r := k.Run(context.Background(), newTask(1, 1), &bytes.Buffer{})
	if r.Outcome != job.OutcomeInfraError || !strings.Contains(r.Reason, "did not start") {
		t.Errorf("%+v", r)
	}
	if getPod(cs, "job-1") != nil {
		t.Error("pod was left behind")
	}
}

func TestPodDeletedByOthers(t *testing.T) {
	k, cs := newFake()
	res, _ := runAsync(k, context.Background(), newTask(1, 1))
	setState(t, cs, waitPod(t, cs, "job-1", anyPod), corev1.PodRunning, isRunning)
	time.Sleep(50 * time.Millisecond)
	if err := cs.CoreV1().Pods(ns).Delete(context.Background(), "job-1", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if r := <-res; r.Outcome != job.OutcomeInfraError {
		t.Errorf("%+v", r)
	}
}

func TestRejectedPodIsTheJobsFault(t *testing.T) {
	k, cs := newFake()
	cs.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewBadRequest("bad image")
	})
	if r := k.Run(context.Background(), newTask(1, 1), &bytes.Buffer{}); r.Outcome != job.OutcomeStartFailed {
		t.Errorf("%+v", r)
	}
}

func TestSweepRemovesOnlyDeadAttempts(t *testing.T) {
	k, cs := newFake()
	bg := context.Background()
	for id := range int64(3) {
		if _, err := k.create(bg, newTask(id+1, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cs.CoreV1().Pods(ns).Create(bg, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "unrelated"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	n, err := k.Sweep(bg, func(_ context.Context, refs []store.Ref) (map[store.Ref]bool, error) {
		return map[store.Ref]bool{{JobID: 2, Attempt: 1}: true}, nil
	})
	if err != nil || n != 2 {
		t.Errorf("removed %d, %v; want 2", n, err)
	}
	if getPod(cs, "job-2") == nil || getPod(cs, "unrelated") == nil {
		t.Error("a pod that should stay was removed")
	}
	// If the database cannot answer, nothing may be deleted.
	if _, err := k.Sweep(bg, func(context.Context, []store.Ref) (map[store.Ref]bool, error) {
		return nil, fmt.Errorf("database is away")
	}); err == nil || getPod(cs, "job-2") == nil {
		t.Error("swept without knowing what is live")
	}
}

func TestPodResult(t *testing.T) {
	waiting := func(reason string) corev1.ContainerState {
		return corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}
	}
	now := metav1.Now()
	for _, tc := range []struct {
		name  string
		phase corev1.PodPhase
		state corev1.ContainerState
		edit  func(*corev1.Pod)
		want  job.Outcome
	}{
		{"ok", corev1.PodSucceeded, ended(0, "Completed"), nil, job.OutcomeSucceeded},
		{"non-zero exit", corev1.PodFailed, ended(2, "Error"), nil, job.OutcomeFailed},
		{"out of memory", corev1.PodFailed, ended(137, "OOMKilled"), nil, job.OutcomeOOMKilled},
		{"no such command", corev1.PodFailed, ended(128, "StartError"), nil, job.OutcomeStartFailed},
		{"no such image", corev1.PodPending, waiting("ErrImagePull"), nil, job.OutcomeStartFailed},
		{"deadline backstop", corev1.PodFailed, ended(143, "Error"), func(p *corev1.Pod) { p.Status.Reason = "DeadlineExceeded" }, job.OutcomeTimedOut},
		{"evicted", corev1.PodFailed, ended(137, "Error"), func(p *corev1.Pod) { p.Status.Reason = "Evicted" }, job.OutcomeInfraError},
		{"deleted from outside", corev1.PodFailed, ended(143, "Error"), func(p *corev1.Pod) { p.DeletionTimestamp = &now }, job.OutcomeInfraError},
		{"finished while being deleted", corev1.PodSucceeded, ended(0, ""), func(p *corev1.Pod) { p.DeletionTimestamp = &now }, job.OutcomeSucceeded},
		{"drained node", corev1.PodFailed, ended(143, "Error"), func(p *corev1.Pod) {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue}}
		}, job.OutcomeInfraError},
	} {
		p := &corev1.Pod{Status: corev1.PodStatus{Phase: tc.phase,
			ContainerStatuses: []corev1.ContainerStatus{{Name: container, State: tc.state}}}}
		if tc.edit != nil {
			tc.edit(p)
		}
		if got := podResult(p, newTask(1, 1)); got.Outcome != tc.want {
			t.Errorf("%s: %+v, want %s", tc.name, got, tc.want)
		}
	}
}

func TestPodSpec(t *testing.T) {
	k, _ := newFake()
	tk := newTask(1, 1)
	tk.Spec.Command = []string{"echo", "$(HOME) $$"}
	tk.Spec.Env = map[string]string{"X": "$(Y)"}
	p := k.podFor(tk)
	c := p.Spec.Containers[0]
	if c.Args[1] != "$$(HOME) $$$$" || c.Env[len(c.Env)-1].Value != "$$(Y)" {
		t.Errorf("Kubernetes would rewrite the job's text: %q %q", c.Args, c.Env)
	}
	if c.Resources.Limits.Cpu().MilliValue() != 250 || c.Resources.Limits.Memory().Value() != 128<<20 {
		t.Errorf("limits %v", c.Resources.Limits)
	}
	if *p.Spec.AutomountServiceAccountToken || *c.SecurityContext.AllowPrivilegeEscalation {
		t.Error("job pods must get no cluster credentials and no extra privileges")
	}
}
