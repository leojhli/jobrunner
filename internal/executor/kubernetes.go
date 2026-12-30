package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	"jobrunner/internal/job"
	"jobrunner/internal/store"
)

const (
	labelApp      = "app.kubernetes.io/managed-by"
	labelAppValue = "jobrunner"
	labelJob      = "jobrunner/job"
	labelAttempt  = "jobrunner/attempt"
	container     = "job"
	killGrace     = 5 // seconds between SIGTERM and SIGKILL
)

// Kubernetes runs each attempt as a pod.
//
// Every attempt of a job uses the same pod name, so the API server itself
// guarantees that at most one exists. Before a new attempt starts, it deletes
// the previous attempt's pod and waits until that is really gone. This closes
// the gap leases leave open: a dead worker cannot stop its pod, so an expired
// lease alone does not prove that the old container has stopped.
type Kubernetes struct {
	pods         typedcorev1.PodInterface
	startTimeout time.Duration
	log          *slog.Logger
}

func NewKubernetes(cs kubernetes.Interface, namespace string, startTimeout time.Duration, log *slog.Logger) *Kubernetes {
	return &Kubernetes{pods: cs.CoreV1().Pods(namespace), startTimeout: startTimeout, log: log}
}

var (
	errStartTimeout = errors.New("start timeout")
	errSuperseded   = errors.New("a newer attempt is already running")
	errPodGone      = errors.New("pod was deleted while the job was running")
)

func (k *Kubernetes) Run(parent context.Context, t Task, out io.Writer) Result {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	startTimer := time.AfterFunc(k.startTimeout, func() { cancel(errStartTimeout) })
	defer startTimer.Stop()

	pod, err := k.create(ctx, t)
	if err != nil {
		if apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) {
			return Result{Outcome: job.OutcomeStartFailed, Reason: err.Error()}
		}
		// The create may have gone through even though we saw an error or gave up.
		k.deleteAttempt(t.Ref)
		return k.interrupted(ctx, t, err)
	}

	var logsDone chan struct{}
	var runTimer *time.Timer
	pod, err = k.follow(ctx, pod, func(p *corev1.Pod) (bool, error) {
		cs := containerStatus(p)
		if cs != nil && logsDone == nil && (cs.State.Running != nil || cs.State.Terminated != nil) {
			startTimer.Stop()
			runTimer = time.AfterFunc(t.timeout(), func() { cancel(errTimeout) })
			logsDone = make(chan struct{})
			go func() {
				defer close(logsDone)
				k.streamLogs(ctx, p.Name, out)
			}()
		}
		if cs != nil && cs.State.Waiting != nil {
			switch w := cs.State.Waiting; w.Reason {
			case "ErrImagePull", "ImagePullBackOff", "InvalidImageName", "ErrImageNeverPull",
				"CreateContainerConfigError", "CreateContainerError", "RunContainerError":
				return true, nil
			}
		}
		return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed, nil
	})
	if runTimer != nil {
		runTimer.Stop()
	}
	if err != nil {
		k.kill(pod)
		if logsDone != nil {
			<-logsDone
		}
		return k.interrupted(ctx, t, err)
	}
	if logsDone != nil {
		select {
		case <-logsDone:
		case <-time.After(10 * time.Second):
			fmt.Fprintln(out, "[jobrunner: gave up waiting for the rest of the output]")
		}
	}
	k.delete(pod, 0)
	return podResult(pod, t)
}

// interrupted turns an early stop into a result, based on who asked for it.
func (k *Kubernetes) interrupted(ctx context.Context, t Task, err error) Result {
	switch cause := context.Cause(ctx); {
	case cause == errTimeout:
		return Result{Outcome: job.OutcomeTimedOut, Reason: timeoutReason(t)}
	case cause == errStartTimeout:
		return Result{Outcome: job.OutcomeInfraError,
			Reason: fmt.Sprintf("container did not start within %s (cluster full, or image still downloading)", k.startTimeout)}
	case cause != nil:
		return Result{Outcome: Interrupted}
	}
	return Result{Outcome: job.OutcomeInfraError, Reason: err.Error()}
}

// create starts this attempt's pod after making sure no older one is left.
func (k *Kubernetes) create(ctx context.Context, t Task) (*corev1.Pod, error) {
	spec := k.podFor(t)
	for {
		pod, err := k.pods.Create(ctx, spec, metav1.CreateOptions{})
		if !apierrors.IsAlreadyExists(err) {
			return pod, err
		}
		old, err := k.pods.Get(ctx, spec.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		switch ref, ok := refOf(old); {
		case !ok:
			return nil, fmt.Errorf("pod %s exists but was not created by jobrunner", old.Name)
		case ref.Attempt > t.Attempt:
			return nil, errSuperseded // we are the stale one; leave it alone
		case ref.Attempt == t.Attempt:
			return old, nil // our own create went through but its reply was lost
		}
		if old.DeletionTimestamp == nil {
			k.log.Info("removing pod left by an earlier attempt", "pod", old.Name, "attempt", t.Attempt)
			if err := k.pods.Delete(ctx, old.Name, deleteOptions(old.UID, killGrace)); err != nil &&
				!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				return nil, err
			}
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
	}
}

func (k *Kubernetes) podFor(t Task) *corev1.Pod {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:              *resource.NewMilliQuantity(int64(t.Spec.CPUMillis), resource.DecimalSI),
		corev1.ResourceMemory:           *resource.NewQuantity(int64(t.Spec.MemoryMB)<<20, resource.BinarySI),
		corev1.ResourceEphemeralStorage: resource.MustParse("1Gi"),
	}
	// Kubernetes expands $(NAME) in args and env values; jobs should get their
	// text exactly as submitted, and "$$" is the escape for "$".
	literal := func(s string) string { return strings.ReplaceAll(s, "$", "$$") }
	args := make([]string, len(t.Spec.Command))
	for i, a := range t.Spec.Command {
		args[i] = literal(a)
	}
	env := []corev1.EnvVar{
		{Name: "JOBRUNNER_JOB_ID", Value: strconv.FormatInt(t.JobID, 10)},
		{Name: "JOBRUNNER_ATTEMPT", Value: strconv.Itoa(t.Attempt)},
	}
	for _, name := range slices.Sorted(maps.Keys(t.Spec.Env)) {
		env = append(env, corev1.EnvVar{Name: name, Value: literal(t.Spec.Env[name])})
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: podName(t.JobID),
			Labels: map[string]string{
				labelApp:     labelAppValue,
				labelJob:     strconv.FormatInt(t.JobID, 10),
				labelAttempt: strconv.Itoa(t.Attempt),
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			// A backstop for when the worker is gone; normally the worker acts first.
			ActiveDeadlineSeconds:         ptr(int64((k.startTimeout + t.timeout() + time.Minute).Seconds())),
			TerminationGracePeriodSeconds: ptr(int64(killGrace)),
			AutomountServiceAccountToken:  ptr(false),
			EnableServiceLinks:            ptr(false),
			SecurityContext: &corev1.PodSecurityContext{
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []corev1.Container{{
				Name:      container,
				Image:     t.Spec.Image,
				Args:      args, // like docker run: keeps the image's entrypoint
				Env:       env,
				Resources: corev1.ResourceRequirements{Requests: limits, Limits: limits},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: ptr(false),
					Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
			}},
		},
	}
}

// follow calls done with every state of the pod until it returns true. The
// returned pod is the latest one seen and is never nil.
func (k *Kubernetes) follow(ctx context.Context, pod *corev1.Pod, done func(*corev1.Pod) (bool, error)) (*corev1.Pod, error) {
	uid := pod.UID
	failures := 0
	for {
		// Read the pod again after every dropped watch, so no change is missed.
		p, err := k.pods.Get(ctx, pod.Name, metav1.GetOptions{})
		switch {
		case ctx.Err() != nil:
			return pod, context.Cause(ctx)
		case apierrors.IsNotFound(err) || err == nil && p.UID != uid:
			return pod, errPodGone
		case err != nil:
			if failures++; failures > 10 {
				return pod, fmt.Errorf("lost contact with the Kubernetes API: %w", err)
			}
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
			}
			continue
		}
		failures = 0
		pod = p
		if ok, err := done(pod); ok || err != nil {
			return pod, err
		}
		w, err := k.pods.Watch(ctx, metav1.ListOptions{
			FieldSelector:   fields.OneTermEqualSelector("metadata.name", pod.Name).String(),
			ResourceVersion: pod.ResourceVersion,
			TimeoutSeconds:  ptr(int64(300)),
		})
		if err != nil {
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
			}
			continue
		}
		pod, err = consume(ctx, w, pod, done)
		w.Stop()
		if err != errWatchEnded {
			return pod, err
		}
	}
}

var errWatchEnded = errors.New("watch ended")

func consume(ctx context.Context, w watch.Interface, pod *corev1.Pod, done func(*corev1.Pod) (bool, error)) (*corev1.Pod, error) {
	uid := pod.UID
	for {
		select {
		case <-ctx.Done():
			return pod, context.Cause(ctx)
		case ev, open := <-w.ResultChan():
			p, isPod := ev.Object.(*corev1.Pod)
			if !open || !isPod {
				return pod, errWatchEnded
			}
			if p.UID != uid || ev.Type == watch.Deleted {
				return pod, errPodGone
			}
			pod = p
			if ok, err := done(pod); ok || err != nil {
				return pod, err
			}
		}
	}
}

func (k *Kubernetes) streamLogs(ctx context.Context, name string, out io.Writer) {
	opts := &corev1.PodLogOptions{Container: container, Follow: true}
	var err error
	for range 5 { // the kubelet can refuse for a moment right after the start
		var body io.ReadCloser
		body, err = k.pods.GetLogs(name, opts).Stream(ctx)
		if err == nil {
			_, err = io.Copy(out, body)
			body.Close()
			if err != nil && ctx.Err() == nil {
				fmt.Fprintf(out, "\n[jobrunner: output was cut off: %v]\n", err)
			}
			return
		}
		select {
		case <-time.After(300 * time.Millisecond):
		case <-ctx.Done():
			return
		}
	}
	fmt.Fprintf(out, "[jobrunner: could not read output: %v]\n", err)
}

// kill stops a pod and waits until it is gone, so that "cancelled" and "timed
// out" mean the container has really stopped. It runs on its own clock because
// the attempt's context is already cancelled by now.
func (k *Kubernetes) kill(pod *corev1.Pod) {
	k.delete(pod, killGrace)
	ctx, cancel := context.WithTimeout(context.Background(), (killGrace+5)*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		p, err := k.pods.Get(ctx, pod.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) || err == nil && p.UID != pod.UID {
			return
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	k.log.Warn("pod is still stopping; a later attempt will wait for it", "pod", pod.Name)
}

func (k *Kubernetes) delete(pod *corev1.Pod, grace int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := k.pods.Delete(ctx, pod.Name, deleteOptions(pod.UID, grace))
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		k.log.Warn("could not delete pod; the sweeper will retry", "pod", pod.Name, "error", err)
	}
}

// deleteAttempt removes the pod only if it belongs to exactly this attempt.
func (k *Kubernetes) deleteAttempt(r store.Ref) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pod, err := k.pods.Get(ctx, podName(r.JobID), metav1.GetOptions{})
	if err != nil {
		return
	}
	if ref, ok := refOf(pod); ok && ref == r {
		k.kill(pod)
	}
}

func (k *Kubernetes) Sweep(ctx context.Context, live func(context.Context, []store.Ref) (map[store.Ref]bool, error)) (int, error) {
	// List first and ask the database second. A pod only exists after its claim
	// was committed, so a pod in the list that is not live now is truly left over.
	list, err := k.pods.List(ctx, metav1.ListOptions{LabelSelector: labelApp + "=" + labelAppValue})
	if err != nil {
		return 0, err
	}
	var refs []store.Ref
	pods := map[store.Ref]*corev1.Pod{}
	for i := range list.Items {
		p := &list.Items[i]
		if ref, ok := refOf(p); ok && p.DeletionTimestamp == nil {
			refs = append(refs, ref)
			pods[ref] = p
		}
	}
	if len(refs) == 0 {
		return 0, nil
	}
	alive, err := live(ctx, refs)
	if err != nil {
		return 0, err
	}
	n := 0
	for ref, p := range pods {
		if !alive[ref] {
			k.delete(p, killGrace)
			n++
		}
	}
	return n, nil
}

func podResult(p *corev1.Pod, t Task) Result {
	cs := containerStatus(p)
	if cs != nil && cs.State.Waiting != nil && p.Status.Phase == corev1.PodPending {
		return Result{Outcome: job.OutcomeStartFailed, Reason: join(cs.State.Waiting.Reason, cs.State.Waiting.Message)}
	}
	if p.Status.Reason == "DeadlineExceeded" {
		return Result{Outcome: job.OutcomeTimedOut, Reason: timeoutReason(t)}
	}
	// Evicted, drained, preempted or deleted by someone else: not the job's fault.
	if p.Status.Phase != corev1.PodSucceeded && (p.Status.Reason != "" || p.DeletionTimestamp != nil || disrupted(p)) {
		return Result{Outcome: job.OutcomeInfraError, Reason: join("pod was stopped by the cluster", join(p.Status.Reason, p.Status.Message))}
	}
	if cs == nil || cs.State.Terminated == nil {
		if p.Status.Phase == corev1.PodSucceeded {
			return exited(0)
		}
		return Result{Outcome: job.OutcomeInfraError, Reason: "pod failed without a container status"}
	}
	term := cs.State.Terminated
	code := int(term.ExitCode)
	switch term.Reason {
	case "OOMKilled":
		return Result{Outcome: job.OutcomeOOMKilled, ExitCode: &code, Reason: oomReason(t)}
	case "StartError", "ContainerCannotRun":
		return Result{Outcome: job.OutcomeStartFailed, ExitCode: &code, Reason: join(term.Reason, term.Message)}
	}
	return exited(code)
}

func disrupted(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func containerStatus(p *corev1.Pod) *corev1.ContainerStatus {
	for i := range p.Status.ContainerStatuses {
		if p.Status.ContainerStatuses[i].Name == container {
			return &p.Status.ContainerStatuses[i]
		}
	}
	return nil
}

func podName(jobID int64) string { return fmt.Sprintf("job-%d", jobID) }

func refOf(p *corev1.Pod) (store.Ref, bool) {
	id, err1 := strconv.ParseInt(p.Labels[labelJob], 10, 64)
	attempt, err2 := strconv.Atoi(p.Labels[labelAttempt])
	return store.Ref{JobID: id, Attempt: attempt}, err1 == nil && err2 == nil && p.Labels[labelApp] == labelAppValue
}

func deleteOptions(uid types.UID, grace int64) metav1.DeleteOptions {
	return metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}, GracePeriodSeconds: &grace}
}

func join(a, b string) string {
	if a == "" || b == "" {
		return a + b
	}
	return a + ": " + b
}

func ptr[T any](v T) *T { return &v }
