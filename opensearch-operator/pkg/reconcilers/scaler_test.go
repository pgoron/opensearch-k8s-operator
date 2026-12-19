package reconcilers

import (
	"context"
	"testing"
	"time"

	opsterv1 "github.com/Opster/opensearch-k8s-operator/opensearch-operator/api/v1"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/mocks/github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/reconcilers/k8s"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/helpers"
	"github.com/cisco-open/operator-tools/pkg/reconciler"
	"github.com/jarcoal/httpmock"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const scalerTestClusterName = "shared"

var _ = Describe("Scaler Reconciler", func() {
	var mockClient *k8s.MockK8sClient

	BeforeEach(func() {
		mockClient = k8s.NewMockK8sClient(GinkgoT())
	})

	When("a node pool already scaled to zero is removed from the spec with SmartScaler enabled", func() {
		It("should delete its statefulset", func() {
			// Arrange
			removedPoolSts := givenNodePoolStatefulSet("shared-masterdata-nvme", "masterdata-nvme", 0)
			setupListStatefulSets(mockClient, removedPoolSts)
			setupDeleteStatefulSet(mockClient, removedPoolSts.Name)
			underTest := newScalerReconciler(mockClient, givenSmartScalerClusterWithNodePool("masterdata-lvm"))

			// Act
			_, err := underTest.Reconcile()

			// Assert
			Expect(err).ToNot(HaveOccurred())
			assertStatefulSetDeleted(mockClient, removedPoolSts.Name)
		})
	})
})

func newScalerReconciler(k8sClient *k8s.MockK8sClient, cluster *opsterv1.OpenSearchCluster) *ScalerReconciler {
	return &ScalerReconciler{
		client:   k8sClient,
		ctx:      context.Background(),
		recorder: &helpers.MockEventRecorder{},
		instance: cluster,
	}
}

func givenSmartScalerClusterWithNodePool(nodePoolComponent string) *opsterv1.OpenSearchCluster {
	return &opsterv1.OpenSearchCluster{
		ObjectMeta: metav1.ObjectMeta{Name: scalerTestClusterName, Namespace: "opensearchs05"},
		Spec: opsterv1.ClusterSpec{
			ConfMgmt:  opsterv1.ConfMgmt{SmartScaler: true},
			NodePools: []opsterv1.NodePool{{Component: nodePoolComponent, Replicas: 3}},
		},
	}
}

func givenNodePoolStatefulSet(name string, nodePoolComponent string, replicas int32) appsv1.StatefulSet {
	return appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "opensearchs05",
			Labels: map[string]string{
				helpers.ClusterLabel:  scalerTestClusterName,
				helpers.NodePoolLabel: nodePoolComponent,
			},
		},
		Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(replicas)},
	}
}

func setupListStatefulSets(k8sClient *k8s.MockK8sClient, statefulSets ...appsv1.StatefulSet) {
	k8sClient.EXPECT().ListStatefulSets(mock.Anything, mock.Anything).
		Return(appsv1.StatefulSetList{Items: statefulSets}, nil)
}

func setupDeleteStatefulSet(k8sClient *k8s.MockK8sClient, name string) {
	k8sClient.EXPECT().ReconcileResource(statefulSetNamed(name), reconciler.StateAbsent).
		Return(&ctrl.Result{}, nil)
}

func assertStatefulSetDeleted(k8sClient *k8s.MockK8sClient, name string) {
	k8sClient.AssertCalled(GinkgoT(), "ReconcileResource", statefulSetNamed(name), reconciler.StateAbsent)
}

func statefulSetNamed(name string) interface{} {
	return mock.MatchedBy(func(object runtime.Object) bool {
		sts, isStatefulSet := object.(*appsv1.StatefulSet)
		return isStatefulSet && sts.Name == name
	})
}

func scaleTest(t *testing.T, smart, removed bool, phase string) (*ScalerReconciler, *k8s.MockK8sClient, *httpmock.MockTransport) {
	t.Helper()
	c := k8s.NewMockK8sClient(t)
	cluster := givenSmartScalerClusterWithNodePool("data")
	cluster.Spec.General.ServiceName = "shared"
	cluster.Spec.ConfMgmt.SmartScaler = smart
	cluster.Spec.NodePools[0].Replicas = 0
	if removed {
		cluster.Spec.NodePools = nil
	}
	if phase != "" {
		cluster.Status.ComponentsStatus = []opsterv1.ComponentStatus{{Component: "Scaler", Description: "data", Status: phase}}
	}
	r := newScalerReconciler(c, cluster)
	tr := httpmock.NewMockTransport()
	tr.RegisterResponder("HEAD", "/", httpmock.NewStringResponder(200, ""))
	tr.RegisterResponder("GET", "/", httpmock.NewStringResponder(200, "{}"))
	tr.RegisterResponder("GET", "/_cluster/health", httpmock.NewStringResponder(200, `{"status":"green"}`))
	r.osClientTransport = tr
	return r, c, tr
}

func TestScaleDownBlocked(t *testing.T) {
	for _, tc := range []struct {
		name           string
		smart, removed bool
		phase          string
	}{
		{"before exclusion", true, false, ""},
		{"after drain", true, false, "Drained"},
		{"without drain", false, false, ""},
		{"remove before exclusion", true, true, ""},
		{"remove after drain", true, true, "Drained"},
		{"remove without drain", false, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c, _ := scaleTest(t, tc.smart, tc.removed, tc.phase)
			sts := givenNodePoolStatefulSet("shared-data", "data", 2)
			setupListStatefulSets(c, sts)
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "shared-data-1", Namespace: sts.Namespace}}
			c.EXPECT().DryRunEvictPod(pod).Return(apierrors.NewTooManyRequests("PDB exhausted", 0)).Once()
			result, err := r.Reconcile()
			require.NoError(t, err)
			require.Equal(t, ctrl.Result{Requeue: true, RequeueAfter: 10 * time.Second}, result)
		})
	}
}

func TestScaleDownShardCheckError(t *testing.T) {
	r, c, tr := scaleTest(t, true, false, "Excluded")
	setupListStatefulSets(c, givenNodePoolStatefulSet("shared-data", "data", 1))
	tr.RegisterResponder("GET", "/_cat/shards", httpmock.NewStringResponder(500, "invalid response"))
	_, err := r.Reconcile()
	require.ErrorContains(t, err, "invalid character")
}

func TestScaleDownOnePoolAtATime(t *testing.T) {
	for _, smart := range []bool{false, true} {
		r, c, tr := scaleTest(t, smart, true, "")
		sts := givenNodePoolStatefulSet("shared-data", "data", 1)
		other := givenNodePoolStatefulSet("shared-other", "other", 2)
		setupListStatefulSets(c, other, sts)
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "shared-data-0", Namespace: sts.Namespace}}
		checks := 1
		if smart {
			checks++
			tr.RegisterResponder("GET", "/_cluster/settings", httpmock.NewStringResponder(200, "{}"))
			tr.RegisterResponder("PUT", "/_cluster/settings", httpmock.NewStringResponder(200, "{}"))
			tr.RegisterResponder("GET", "/_cat/shards", httpmock.NewStringResponder(200, "[]"))
		}
		c.EXPECT().DryRunEvictPod(pod).Return(nil).Times(checks)
		c.EXPECT().UpdateOpenSearchClusterStatus(mock.Anything, mock.Anything).Run(func(_ client.ObjectKey, update func(*opsterv1.OpenSearchCluster)) {
			update(r.instance)
		}).Return(nil)
		if smart {
			for _, phase := range []string{"Excluded", "Drained"} {
				_, err := r.Reconcile()
				require.NoError(t, err)
				require.Equal(t, phase, r.instance.Status.ComponentsStatus[0].Status)
			}
		}
		c.EXPECT().ReconcileResource(mock.MatchedBy(func(obj runtime.Object) bool {
			s := obj.(*appsv1.StatefulSet)
			return s.Name == sts.Name && *s.Spec.Replicas == 0
		}), reconciler.StatePresent).Return(nil, nil).Once()
		result, err := r.Reconcile()
		require.NoError(t, err)
		require.True(t, result.Requeue)
		require.Equal(t, "Waiting", r.instance.Status.ComponentsStatus[0].Status)
	}
}

func TestRemovedPoolWaitsForTermination(t *testing.T) {
	r, c, tr := scaleTest(t, true, true, "Waiting")
	sts := givenNodePoolStatefulSet("shared-data", "data", 0)
	// The unfinished removal must take priority over a new reduction.
	setupListStatefulSets(c, givenNodePoolStatefulSet("shared-a", "a", 2), sts)
	c.EXPECT().GetPod("shared-data-0", sts.Namespace).Return(corev1.Pod{}, nil).Once()
	result, err := r.Reconcile()
	require.NoError(t, err)
	require.True(t, result.Requeue)

	tr.RegisterResponder("GET", "/_cluster/settings", httpmock.NewStringResponder(200, "{}"))
	c.EXPECT().GetPod("shared-data-0", sts.Namespace).Return(corev1.Pod{}, apierrors.NewNotFound(corev1.Resource("pods"), "shared-data-0")).Once()
	c.EXPECT().UpdateOpenSearchClusterStatus(mock.Anything, mock.Anything).Run(func(_ client.ObjectKey, update func(*opsterv1.OpenSearchCluster)) {
		update(r.instance)
	}).Return(nil).Once()
	result, err = r.Reconcile()
	require.NoError(t, err)
	require.True(t, result.Requeue)
	require.Empty(t, r.instance.Status.ComponentsStatus)
}
