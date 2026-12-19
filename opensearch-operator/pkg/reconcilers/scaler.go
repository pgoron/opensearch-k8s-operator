package reconcilers

import (
	"context"
	"fmt"
	"sort"
	"time"

	opsterv1 "github.com/Opster/opensearch-k8s-operator/opensearch-operator/api/v1"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/opensearch-gateway/services"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/builders"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/helpers"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/reconcilers/k8s"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/reconcilers/util"
	"github.com/cisco-open/operator-tools/pkg/reconciler"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type ScalerReconciler struct {
	client            k8s.K8sClient
	ctx               context.Context
	recorder          record.EventRecorder
	reconcilerContext *ReconcilerContext
	instance          *opsterv1.OpenSearchCluster
	ReconcilerOptions
}

func NewScalerReconciler(
	client client.Client,
	ctx context.Context,
	recorder record.EventRecorder,
	reconcilerContext *ReconcilerContext,
	instance *opsterv1.OpenSearchCluster,
	opts ...ReconcilerOption,
) *ScalerReconciler {
	options := ReconcilerOptions{}
	options.apply(opts...)
	return &ScalerReconciler{
		client:            k8s.NewK8sClient(client, ctx, reconciler.WithLog(log.FromContext(ctx).WithValues("reconciler", "scaler"))),
		ctx:               ctx,
		recorder:          recorder,
		reconcilerContext: reconcilerContext,
		instance:          instance,
		ReconcilerOptions: options,
	}
}

func (r *ScalerReconciler) Reconcile() (ctrl.Result, error) {
	sets, err := r.client.ListStatefulSets(client.InNamespace(r.instance.Namespace),
		client.MatchingLabels{helpers.ClusterLabel: r.instance.Name})
	if err != nil {
		return ctrl.Result{}, err
	}

	// Removed pools follow the same scale-down path, with a target of zero.
	desired := make(map[string]int32)
	for _, pool := range r.instance.Spec.NodePools {
		desired[pool.Component] = pool.Replicas
	}
	active := make(map[string]bool)
	for _, status := range r.instance.Status.ComponentsStatus {
		if status.Component == "Scaler" && status.Status != "Running" {
			active[status.Description] = true
		}
	}
	// Allow scale-ups to supply capacity even when another pool is blocked.
	// Finish any outstanding drain or termination before starting another.
	priority := func(sts appsv1.StatefulSet) int {
		component := sts.Labels[helpers.NodePoolLabel]
		if !active[component] && desired[component] > ptr.Deref(sts.Spec.Replicas, 1) {
			return 0
		}
		if active[component] || sts.Status.Replicas > ptr.Deref(sts.Spec.Replicas, 1) {
			return 1
		}
		return 2
	}
	sort.Slice(sets.Items, func(i, j int) bool {
		a, b := sets.Items[i], sets.Items[j]
		x, y := priority(a), priority(b)
		if x != y {
			return x < y
		}
		return a.Name < b.Name
	})
	for _, sts := range sets.Items {
		component := sts.Labels[helpers.NodePoolLabel]
		if component == "" || sts.Name != builders.StsName(r.instance, &opsterv1.NodePool{Component: component}) || sts.DeletionTimestamp != nil {
			continue
		}
		target, present := desired[component]
		requeue, err := r.reconcileNodePool(sts, component, target)
		if err != nil || requeue {
			return ctrl.Result{Requeue: true, RequeueAfter: 10 * time.Second}, err
		}
		if !present && ptr.Deref(sts.Spec.Replicas, 1) == 0 && sts.Status.Replicas == 0 {
			_, err := r.client.ReconcileResource(&sts, reconciler.StateAbsent)
			return ctrl.Result{Requeue: true, RequeueAfter: time.Second}, err
		}
	}
	return ctrl.Result{}, nil
}

func (r *ScalerReconciler) reconcileNodePool(sts appsv1.StatefulSet, component string, target int32) (bool, error) {
	lg := log.FromContext(r.ctx)
	replicas := ptr.Deref(sts.Spec.Replicas, 1)
	status, found := helpers.FindFirstPartial(r.instance.Status.ComponentsStatus,
		opsterv1.ComponentStatus{Component: "Scaler", Description: component},
		helpers.GetByDescriptionAndComponent)

	// Recover if updating the StatefulSet succeeded but writing Waiting failed.
	if status.Status == "Drained" && len(status.Conditions) > 0 && status.Conditions[0] == helpers.ReplicaHostName(sts, replicas) {
		status.Status = "Waiting"
	}
	if status.Status == "Waiting" {
		// ReadyReplicas alone can match while the removed pod is still terminating.
		if sts.Status.Replicas != replicas || sts.Status.ReadyReplicas != replicas {
			return true, nil
		}
		removedPod := helpers.ReplicaHostName(sts, replicas)
		_, err := r.client.GetPod(removedPod, sts.Namespace)
		if !apierrors.IsNotFound(err) {
			return true, err
		}
		if len(status.Conditions) > 0 || r.instance.Spec.ConfMgmt.SmartScaler {
			if err := r.cleanupExclusionListForPod(removedPod, component); err != nil {
				return true, err
			}
		}
		return true, r.clearScaleStatus(status)
	}

	if sts.Status.Replicas > replicas {
		return true, nil
	}

	if replicas <= target {
		if found {
			// A spec change can cancel a drain before the replica count changes.
			if replicas > 0 && (status.Status == "Excluded" || status.Status == "Drained") {
				if err := r.cleanupExclusionListForPod(helpers.ReplicaHostName(sts, replicas-1), component); err != nil {
					return true, err
				}
			}
			return true, r.clearScaleStatus(status)
		}
		if replicas < target {
			return r.increaseOneNode(sts, component)
		}
		return false, nil
	}

	if status.Status == "Excluded" {
		return true, r.drainNode(status, sts, component)
	}

	if status.Status != "Drained" {
		safe, err := r.isScaleDownSafe()
		if err != nil || !safe {
			lg.Info("Waiting for green cluster health before scaling down", "pool", component)
			return true, err
		}
	}

	// A dry-run does not reserve the disruption budget. Check before exclusion
	// and again on the later reconciliation that reduces the replica count.
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: helpers.ReplicaHostName(sts, replicas-1), Namespace: sts.Namespace,
	}}
	if err := r.client.DryRunEvictPod(pod); err != nil {
		lg.Info("Scale-down eviction dry-run failed, will retry", "pod", pod.Name, "reason", err.Error())
		return true, nil
	}
	if r.instance.Spec.ConfMgmt.SmartScaler && status.Status != "Drained" {
		return true, r.excludeNode(status, sts, component)
	}
	return r.decreaseOneNode(status, sts, component)
}

func (r *ScalerReconciler) clearScaleStatus(status opsterv1.ComponentStatus) error {
	return r.client.UpdateOpenSearchClusterStatus(client.ObjectKeyFromObject(r.instance), func(instance *opsterv1.OpenSearchCluster) {
		instance.Status.ComponentsStatus = helpers.RemoveIt(status, instance.Status.ComponentsStatus)
	})
}

func (r *ScalerReconciler) increaseOneNode(currentSts appsv1.StatefulSet, nodePoolGroupName string) (bool, error) {
	lg := log.FromContext(r.ctx)
	currentSts.Spec.Replicas = ptr.To(ptr.Deref(currentSts.Spec.Replicas, 1) + 1)
	annotations := map[string]string{"cluster-name": r.instance.GetName()}
	lastReplicaNodeName := helpers.ReplicaHostName(currentSts, *currentSts.Spec.Replicas)
	r.recorder.AnnotatedEventf(r.instance, annotations, "Normal", "Scaler", "Start increaseing node %s on %s ", lastReplicaNodeName, nodePoolGroupName)
	_, err := r.client.ReconcileResource(&currentSts, reconciler.StatePresent)
	if err != nil {
		r.recorder.AnnotatedEventf(r.instance, annotations, "Normal", "Scaler", "Failed to add node %s/%s", r.instance.Namespace, r.instance.Name)
		return true, err
	}
	lg.Info(fmt.Sprintf("Group: %s, Added node %s", nodePoolGroupName, lastReplicaNodeName))
	r.recorder.AnnotatedEventf(r.instance, annotations, "Normal", "Scaler", "Added new node %s", lastReplicaNodeName)
	return false, nil
}

func (r *ScalerReconciler) decreaseOneNode(currentStatus opsterv1.ComponentStatus, currentSts appsv1.StatefulSet, nodePoolGroupName string) (bool, error) {
	lg := log.FromContext(r.ctx)
	currentSts.Spec.Replicas = ptr.To(ptr.Deref(currentSts.Spec.Replicas, 1) - 1)
	annotations := map[string]string{"cluster-name": r.instance.GetName()}
	lastReplicaNodeName := helpers.ReplicaHostName(currentSts, *currentSts.Spec.Replicas)
	r.recorder.AnnotatedEventf(r.instance, annotations, "Normal", "Scaler", "Start to decreaseing node %s on %s ", lastReplicaNodeName, nodePoolGroupName)
	_, err := r.client.ReconcileResource(&currentSts, reconciler.StatePresent)
	if err != nil {
		r.recorder.AnnotatedEventf(r.instance, annotations, "Normal", "Scaler", "Failed to remove node - Group-%s . Failed to remove node %s", nodePoolGroupName, lastReplicaNodeName)
		lg.Error(err, fmt.Sprintf("failed to remove node %s", lastReplicaNodeName))
		return true, err
	}
	lg.Info(fmt.Sprintf("Group: %s, Removed node %s", nodePoolGroupName, lastReplicaNodeName))
	err = r.client.UpdateOpenSearchClusterStatus(client.ObjectKeyFromObject(r.instance), func(instance *opsterv1.OpenSearchCluster) {
		waiting := currentStatus
		waiting.Status = "Waiting"
		instance.Status.ComponentsStatus = helpers.Replace(currentStatus, waiting, instance.Status.ComponentsStatus)
	})
	if err != nil {
		lg.Error(err, "failed to update status")
		return false, err
	}

	return true, nil
}

func (r *ScalerReconciler) isScaleDownSafe() (bool, error) {
	lg := log.FromContext(r.ctx)

	clusterClient, err := util.CreateClientForCluster(r.client, r.ctx, r.instance, r.osClientTransport)
	if err != nil {
		lg.Error(err, "failed to create os client")
		return false, err
	}

	health, err := clusterClient.GetHealth()
	if err != nil {
		return false, err
	}

	if health.Status != "green" {
		return false, nil
	}

	return true, nil
}

func (r *ScalerReconciler) cleanupExclusionListForPod(lastReplicaNodeName, nodePoolGroupName string) error {
	lg := log.FromContext(r.ctx)
	annotations := map[string]string{"cluster-name": r.instance.GetName()}

	clusterClient, err := util.CreateClientForCluster(r.client, r.ctx, r.instance, r.osClientTransport)
	if err != nil {
		lg.Error(err, "failed to create os client")
		r.recorder.AnnotatedEventf(r.instance, annotations, "WARN", "failed to remove node exclude", "Group-%s . failed to remove node exclude %s", nodePoolGroupName, lastReplicaNodeName)
		return err
	}

	success, err := services.RemoveExcludeNodeHost(clusterClient, lastReplicaNodeName)
	if !success || err != nil {
		lg.Error(err, fmt.Sprintf("failed to remove exclude node %s", lastReplicaNodeName))
		r.recorder.AnnotatedEventf(r.instance, annotations, "Warning", "Scaler", "Failed to remove node exclude - Group-%s , node  %s", nodePoolGroupName, lastReplicaNodeName)
		return err
	}

	return err
}

func (r *ScalerReconciler) excludeNode(currentStatus opsterv1.ComponentStatus, currentSts appsv1.StatefulSet, nodePoolGroupName string) error {
	lg := log.FromContext(r.ctx)
	annotations := map[string]string{"cluster-name": r.instance.GetName()}

	clusterClient, err := util.CreateClientForCluster(r.client, r.ctx, r.instance, r.osClientTransport)
	if err != nil {
		lg.Error(err, "failed to create os client")
		r.recorder.AnnotatedEventf(r.instance, annotations, "Warning", "Scaler", "Failed to create os client for scaling")
		return err
	}
	// -----  Now start remove node ------
	lastReplicaNodeName := helpers.ReplicaHostName(currentSts, *currentSts.Spec.Replicas-1)

	excluded, err := services.AppendExcludeNodeHost(clusterClient, lastReplicaNodeName)
	if err != nil {
		lg.Error(err, fmt.Sprintf("failed to exclude node %s", lastReplicaNodeName))
		return err
	}
	if excluded {
		componentStatus := opsterv1.ComponentStatus{
			Component:   "Scaler",
			Status:      "Excluded",
			Description: nodePoolGroupName,
		}
		r.recorder.AnnotatedEventf(r.instance, annotations, "Normal", "Scaler", "Finished to Exclude %s/%s", r.instance.Namespace, r.instance.Name)
		lg.Info(fmt.Sprintf("Group: %s, Excluded node: %s", nodePoolGroupName, lastReplicaNodeName))
		err = r.client.UpdateOpenSearchClusterStatus(client.ObjectKeyFromObject(r.instance), func(instance *opsterv1.OpenSearchCluster) {
			instance.Status.ComponentsStatus = helpers.Replace(currentStatus, componentStatus, instance.Status.ComponentsStatus)
		})
		if err != nil {
			lg.Error(err, "failed to update status")
			r.recorder.AnnotatedEventf(r.instance, annotations, "Warning", "Scaler", "Failed to update operator status")
			return err
		}

		return err
	}

	componentStatus := opsterv1.ComponentStatus{
		Component:   "Scaler",
		Status:      "Running",
		Description: nodePoolGroupName,
	}
	r.recorder.AnnotatedEventf(r.instance, annotations, "Normal", "Scaler", "Start sacle %s/%s from %d to %d", r.instance.Namespace, r.instance.Name, *currentSts.Spec.Replicas, *currentSts.Spec.Replicas-1)
	lg.Info(fmt.Sprintf("Group: %s, Failed to exclude node: %s", nodePoolGroupName, lastReplicaNodeName))
	err = r.client.UpdateOpenSearchClusterStatus(client.ObjectKeyFromObject(r.instance), func(instance *opsterv1.OpenSearchCluster) {
		instance.Status.ComponentsStatus = helpers.Replace(currentStatus, componentStatus, instance.Status.ComponentsStatus)
	})
	if err != nil {
		r.recorder.AnnotatedEventf(r.instance, annotations, "Warning", "Scaler", "Group-%s . failed to remove node exclude %s", nodePoolGroupName, lastReplicaNodeName)
		lg.Error(err, "failed to update status")
		return err
	}

	return err
}

func (r *ScalerReconciler) drainNode(currentStatus opsterv1.ComponentStatus, currentSts appsv1.StatefulSet, nodePoolGroupName string) error {
	lg := log.FromContext(r.ctx)
	annotations := map[string]string{"cluster-name": r.instance.GetName()}
	lastReplicaNodeName := helpers.ReplicaHostName(currentSts, *currentSts.Spec.Replicas-1)

	clusterClient, err := util.CreateClientForCluster(r.client, r.ctx, r.instance, r.osClientTransport)
	if err != nil {
		return err
	}
	nodeNotEmpty, err := services.HasShardsOnNode(clusterClient, lastReplicaNodeName)
	if err != nil {
		return err
	}
	if nodeNotEmpty {
		lg.Info(fmt.Sprintf("Group: %s, Waiting for node %s to drain", nodePoolGroupName, lastReplicaNodeName))
		return err
	}

	componentStatus := opsterv1.ComponentStatus{
		Component:   "Scaler",
		Status:      "Drained",
		Conditions:  []string{lastReplicaNodeName},
		Description: nodePoolGroupName,
	}
	lg.Info(fmt.Sprintf("Group: %s, Node %s is drained", nodePoolGroupName, lastReplicaNodeName))
	err = r.client.UpdateOpenSearchClusterStatus(client.ObjectKeyFromObject(r.instance), func(instance *opsterv1.OpenSearchCluster) {
		instance.Status.ComponentsStatus = helpers.Replace(currentStatus, componentStatus, instance.Status.ComponentsStatus)
	})
	if err != nil {
		lg.Error(err, "failed to update status")
		r.recorder.AnnotatedEventf(r.instance, annotations, "Warning", "Scaler", "Failed to update operator status")
		return err
	}
	return err
}
