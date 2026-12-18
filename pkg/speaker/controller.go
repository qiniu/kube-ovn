package speaker

import (
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	kubeinformers "k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	listerv1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	kubeovninformer "github.com/kubeovn/kube-ovn/pkg/client/informers/externalversions"
	kubeovnlister "github.com/kubeovn/kube-ovn/pkg/client/listers/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

const controllerAgentName = "ovn-speaker"

type gwTargetCacheEntry struct {
	podUID           types.UID
	gwRedirectTarget TCRedirectTarget
}

type Controller struct {
	config *Configuration

	// nodesLister/nodesSynced are only initialized when EnableLbSvcAnnounce is enabled,
	// because the node cache is used solely for the local node label gate on Service VIP
	// announcements.
	nodesLister listerv1.NodeLister
	nodesSynced cache.InformerSynced

	podsLister listerv1.PodLister
	podsSynced cache.InformerSynced

	// gwPodsLister watches pods in VpcNatGwNamespace for NodeRouteEIPMode
	// to find vpc-nat-gw pods and check their node placement
	gwPodsLister listerv1.PodLister
	gwPodsSynced cache.InformerSynced

	subnetsLister kubeovnlister.SubnetLister
	subnetSynced  cache.InformerSynced

	servicesLister listerv1.ServiceLister
	servicesSynced cache.InformerSynced

	eipLister kubeovnlister.IptablesEIPLister
	eipSynced cache.InformerSynced

	natgatewayLister kubeovnlister.VpcNatGatewayLister
	natgatewaySynced cache.InformerSynced

	// tcManager 负责管理物理宿主机网卡的 eBPF TC Ingress 过滤器生命周期与 BPF Map 路由表同步
	tcManager        TCManager
	tcCleanupPending bool

	// gwTargetCache 缓存每个网关 Pod UID 对应的 TC 重定向目标，只要网关 Pod 未重建，即完全免去系统调用与重复计算
	nodeRouteMu     sync.Mutex // serialize EIP events, Pod changes and periodic BGP/TC reconciliation
	gwTargetCacheMu sync.RWMutex
	gwTargetCache   map[string]gwTargetCacheEntry

	// eipQueue is used in node-route-eip-mode for processing EIP events
	eipQueue workqueue.TypedRateLimitingInterface[string]

	informerFactory        kubeinformers.SharedInformerFactory
	nodeInformerFactory    kubeinformers.SharedInformerFactory
	podInformerFactory     kubeinformers.SharedInformerFactory
	gwPodsInformerFactory  kubeinformers.SharedInformerFactory
	kubeovnInformerFactory kubeovninformer.SharedInformerFactory
	recorder               record.EventRecorder

	// lastBFDPeerStates caches the most recent BFD session state per peer address.
	// Used by logBFDStatus to suppress repeated logs when state is unchanged.
	lastBFDPeerStates     map[string]string
	lastBFDErrorCounters  bfdErrorCounters
	hasLastBFDStatsSample bool
	lastBFDStatsHasErrors bool

	// lastBGPPeers / lastBFDPeers track the per-peer series exported in the
	// previous metrics collection cycle, keyed by peer address (BGP also keeps
	// the peer ASN needed to delete its label set). They let collectBGPMetrics /
	// collectBFDMetrics delete only the series of peers that disappeared, instead
	// of Reset()-ing every series each cycle, which would expose a brief empty
	// window to a concurrent Prometheus scrape (metric flapping).
	lastBGPPeers map[string]string
	lastBFDPeers map[string]struct{}
}

func NewController(config *Configuration) *Controller {
	utilruntime.Must(kubeovnv1.AddToScheme(scheme.Scheme))
	klog.V(4).Info("Creating event broadcaster")
	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartLogging(klog.Infof)
	eventBroadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: config.KubeClient.CoreV1().Events(corev1.NamespaceAll)})
	recorder := eventBroadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: controllerAgentName})

	informerFactory := kubeinformers.NewSharedInformerFactoryWithOptions(config.KubeClient, 0,
		kubeinformers.WithTransform(util.TrimManagedFields),
		kubeinformers.WithTweakListOptions(func(listOption *metav1.ListOptions) {
			listOption.AllowWatchBookmarks = true
		}))
	var nodeInformerFactory kubeinformers.SharedInformerFactory
	if config.EnableLbSvcAnnounce {
		nodeInformerFactory = kubeinformers.NewSharedInformerFactoryWithOptions(config.KubeClient, 0,
			kubeinformers.WithTransform(util.TrimManagedFields),
			kubeinformers.WithTweakListOptions(func(listOption *metav1.ListOptions) {
				listOption.FieldSelector = "metadata.name=" + config.NodeName
				listOption.AllowWatchBookmarks = true
			}))
	}
	podInformerFactory := kubeinformers.NewSharedInformerFactoryWithOptions(config.KubeClient, 0,
		kubeinformers.WithTransform(util.TrimManagedFields),
		kubeinformers.WithTweakListOptions(func(listOption *metav1.ListOptions) {
			listOption.FieldSelector = "spec.hostNetwork=false"
			listOption.AllowWatchBookmarks = true
		}))

	// gwPodsInformerFactory watches pods in VpcNatGwNamespace for NodeRouteEIPMode
	// to locate vpc-nat-gw pods (no hostNetwork filter applied)
	var gwPodsInformerFactory kubeinformers.SharedInformerFactory
	if config.NodeRouteEIPMode {
		gwPodsInformerFactory = kubeinformers.NewSharedInformerFactoryWithOptions(config.KubeClient, 0,
			kubeinformers.WithNamespace(config.VpcNatGwNamespace),
			kubeinformers.WithTransform(util.TrimManagedFields),
			kubeinformers.WithTweakListOptions(func(listOption *metav1.ListOptions) {
				listOption.AllowWatchBookmarks = true
			}))
	}

	kubeovnInformerFactory := kubeovninformer.NewSharedInformerFactoryWithOptions(config.KubeOvnClient, 0,
		kubeovninformer.WithTransform(util.TrimManagedFields),
		kubeovninformer.WithTweakListOptions(func(listOption *metav1.ListOptions) {
			listOption.AllowWatchBookmarks = true
		}))

	podInformer := podInformerFactory.Core().V1().Pods()
	subnetInformer := kubeovnInformerFactory.Kubeovn().V1().Subnets()
	serviceInformer := informerFactory.Core().V1().Services()
	eipInformer := kubeovnInformerFactory.Kubeovn().V1().IptablesEIPs()
	natgatewayInformer := kubeovnInformerFactory.Kubeovn().V1().VpcNatGateways()

	var nodesLister listerv1.NodeLister
	nodesSynced := cache.InformerSynced(func() bool { return true })
	if nodeInformerFactory != nil {
		nodeInformer := nodeInformerFactory.Core().V1().Nodes()
		nodesLister = nodeInformer.Lister()
		nodesSynced = nodeInformer.Informer().HasSynced
	}

	controller := &Controller{
		config: config,

		nodesLister:      nodesLister,
		nodesSynced:      nodesSynced,
		podsLister:       podInformer.Lister(),
		podsSynced:       podInformer.Informer().HasSynced,
		subnetsLister:    subnetInformer.Lister(),
		subnetSynced:     subnetInformer.Informer().HasSynced,
		servicesLister:   serviceInformer.Lister(),
		servicesSynced:   serviceInformer.Informer().HasSynced,
		eipLister:        eipInformer.Lister(),
		eipSynced:        eipInformer.Informer().HasSynced,
		natgatewayLister: natgatewayInformer.Lister(),
		natgatewaySynced: natgatewayInformer.Informer().HasSynced,
		tcManager:        NewTCManager(config),
		tcCleanupPending: config.NodeRouteEIPMode && !config.EnableTcBpfRedirect,
		gwTargetCache:    make(map[string]gwTargetCacheEntry),

		informerFactory:        informerFactory,
		nodeInformerFactory:    nodeInformerFactory,
		podInformerFactory:     podInformerFactory,
		gwPodsInformerFactory:  gwPodsInformerFactory,
		kubeovnInformerFactory: kubeovnInformerFactory,
		recorder:               recorder,
	}

	// Initialize gwPodsLister for NodeRouteEIPMode
	if config.NodeRouteEIPMode && gwPodsInformerFactory != nil {
		gwPodsInformer := gwPodsInformerFactory.Core().V1().Pods()
		controller.gwPodsLister = gwPodsInformer.Lister()
		controller.gwPodsSynced = gwPodsInformer.Informer().HasSynced
		controller.initNodeRouteEIPMode()
	}

	if config.EnableMetrics {
		registerSpeakerMetrics()
	}

	return controller
}

func (c *Controller) Run(stopCh <-chan struct{}) {
	defer utilruntime.HandleCrash()
	defer c.shutdownNodeRouteEIPWorkers()

	c.informerFactory.Start(stopCh)
	if c.nodeInformerFactory != nil {
		c.nodeInformerFactory.Start(stopCh)
	}
	c.podInformerFactory.Start(stopCh)
	c.kubeovnInformerFactory.Start(stopCh)

	// Start gwPodsInformerFactory for NodeRouteEIPMode
	if c.gwPodsInformerFactory != nil {
		c.gwPodsInformerFactory.Start(stopCh)
	}

	cacheSyncs := []cache.InformerSynced{c.podsSynced, c.subnetSynced, c.servicesSynced, c.eipSynced}
	cacheSyncs = append(cacheSyncs, c.nodesSynced)
	if c.gwPodsSynced != nil {
		cacheSyncs = append(cacheSyncs, c.gwPodsSynced)
	}

	if !cache.WaitForCacheSync(stopCh, cacheSyncs...) {
		util.LogFatalAndExit(nil, "failed to wait for caches to sync")
		return
	}

	klog.Info("Started workers")

	if c.config.NodeRouteEIPMode {
		defer func() {
			if err := c.tcManager.Close(); err != nil {
				klog.Errorf("failed to close TC EIP manager: %v", err)
			}
		}()
	}

	// Start node-route-eip workers if in that mode
	if c.config.NodeRouteEIPMode {
		c.startNodeRouteEIPWorkers(stopCh, 1)
		// Enqueue all ready EIPs on startup for route recovery
		if err := c.enqueueAllReadyEIPs(); err != nil {
			klog.Errorf("failed to enqueue ready EIPs on startup: %v", err)
		}
	}

	trigger := make(chan struct{}, 1)
	if c.config.NatGwMode {
		go watchLocalAddresses(stopCh, trigger, netlinkAddrSubscribe)
	}
	go runReconcileLoop(stopCh, trigger, reconcileInterval, c.Reconcile)

	<-stopCh
	klog.Info("Shutting down workers")
}

// Reconcile is the periodic reconciliation entry point.
//
// EIP announcement mode (mutually exclusive — pick exactly one):
//
//	--nat-gw-mode:          Speaker runs INSIDE the NAT gateway pod (overlay network).
//	                        Announces IptablesEIP addresses via syncEIPRoutes().
//	--node-route-eip-mode:  Speaker runs on the HOST network of the node where the
//	                        vpc-nat-gw pod resides. Announces IptablesEIP addresses
//	                        for local nat-gw pods via syncNodeRouteEIPs().
//
// The two modes above are mutually exclusive because they both claim ownership of IptablesEIP
// BGP routes and would conflict if run together.
//
// Service VIP announcement (independent from IptablesEIP, but not enabled in every mode):
//
//	--enable-lb-svc-announce:
//	    Announces LoadBalancer Service ingress IPs (VIPs live on kube-ipvs0 on
//	    every node, managed by kube-proxy/iptables). This plane is orthogonal to
//	    IptablesEIP — different resources, different network plane, no conflict.
//	    Supported execution paths:
//	    1. Default mode: syncSubnetRoutes() includes Service VIP prefixes.
//	    2. node-route-eip-mode: syncNodeRouteEIPs() merges Service VIP prefixes
//	       (expectedBgpLbServiceEip) into the expected set before reconciling.
//	    nat-gw-mode does not participate in Service VIP announcement; it only
//	    announces NAT gateway EIPs from inside the gateway pod.
func (c *Controller) Reconcile() {
	if c.tcCleanupPending {
		if err := c.tcManager.Clean(); err != nil {
			klog.Errorf("failed to clean up disabled TC EIP redirection, will retry on next reconcile: %v", err)
		} else {
			c.tcCleanupPending = false
		}
	}

	switch {
	case c.config.NatGwMode:
		// EIP plane (nat-gw-mode): speaker runs inside the NAT gateway pod and
		// announces IptablesEIP addresses from within the overlay network.
		if err := c.syncEIPRoutes(); err != nil {
			klog.Errorf("failed to reconcile EIPs: %s", err.Error())
		}
	case c.config.NodeRouteEIPMode:
		// EIP plane (node-route-eip-mode): speaker runs on the host network and
		// announces IptablesEIP addresses for local vpc-nat-gw pods.
		// Service VIP plane (enable-lb-svc-announce) is merged inside
		// ReconcileNodeRouteEIPs() when the corresponding flag is set.
		c.ReconcileNodeRouteEIPs()
	default:
		// Default: Pod/Subnet/Service VIP announcements without EIP mode.
		c.syncSubnetRoutes()
	}

	c.logBFDStatus()

	if c.config.EnableMetrics {
		c.collectMetrics()
	}
}
