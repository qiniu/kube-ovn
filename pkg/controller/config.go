package controller

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	attachnetclientset "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/client/clientset/versioned"
	"github.com/spf13/pflag"
	extClientSet "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
	"kubevirt.io/client-go/kubecli"
	anpclientset "sigs.k8s.io/network-policy-api/pkg/client/clientset/versioned"

	clientset "github.com/kubeovn/kube-ovn/pkg/client/clientset/versioned"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

// Configuration is the controller conf
type Configuration struct {
	OvnNbAddr              string
	OvnSbAddr              string
	OvnTimeout             int
	OvsDbConnectTimeout    int
	OvsDbConnectMaxRetry   int
	OvsDbInactivityTimeout int
	CustCrdRetryMaxDelay   int
	CustCrdRetryMinDelay   int
	KubeConfigFile         string
	KubeRestConfig         *rest.Config

	KubeClient      kubernetes.Interface
	KubeOvnClient   clientset.Interface
	AnpClient       anpclientset.Interface
	AttachNetClient attachnetclientset.Interface
	KubevirtClient  kubecli.KubevirtClient
	ExtClient       extClientSet.Interface

	KubeFactoryClient    kubernetes.Interface
	KubeOvnFactoryClient clientset.Interface

	DefaultLogicalSwitch      string
	DefaultCIDR               string
	DefaultGateway            string
	DefaultExcludeIps         string
	DefaultGatewayCheck       bool
	DefaultLogicalGateway     bool
	DefaultU2OInterconnection bool

	ClusterRouter     string
	NodeSwitch        string
	NodeSwitchCIDR    string
	NodeSwitchGateway string

	ServiceClusterIPRange string

	ClusterTCPLoadBalancer         string
	ClusterUDPLoadBalancer         string
	ClusterSctpLoadBalancer        string
	ClusterTCPSessionLoadBalancer  string
	ClusterUDPSessionLoadBalancer  string
	ClusterSctpSessionLoadBalancer string

	PodName      string
	PodNamespace string
	PodNicType   string

	WorkerNum       int
	PprofPort       int32
	EnablePprof     bool
	SecureServing   bool
	NodePgProbeTime int

	NetworkType             string
	DefaultProviderName     string
	DefaultHostInterface    string
	DefaultExchangeLinkName bool
	DefaultVlanName         string
	DefaultVlanID           int
	LsDnatModDlDst          bool
	LsCtSkipDstLportIPs     bool

	// EnableOvnLB enables the OVN load balancer implementation. The flag that sets it keeps its
	// historical name (--enable-lb), which is a user-facing interface.
	EnableOvnLB       bool
	EnableNP          bool
	EnableEipSnat     bool
	EnableExternalVpc bool
	EnableEcmp        bool
	EnableKeepVMIP    bool
	// EnablePodLbSvc runs one Pod per LoadBalancer Service, which forwards the Service's EIP to its
	// backends with iptables. The flag that sets it keeps its historical name (--enable-lb-svc).
	EnablePodLbSvc bool
	// EnableGwNftableLbSvc runs LoadBalancer Services through gateway nftables.
	EnableGwNftableLbSvc bool
	// EnableGwNftableSvcClusterIP syncs Service ClusterIPs to gateway nftables.
	EnableGwNftableSvcClusterIP bool
	// EnableGwNftableLanipVip additionally serves every gateway-bound Service through the
	// gateway's lanIP (nftables only, no routes and no loopback addresses needed).
	EnableGwNftableLanipVip     bool
	EnableBgpLbVip              bool
	EnableOVNLBPreferLocal      bool
	EnableMetrics               bool
	EnableANP                   bool
	EnableDNSNameResolver       bool
	EnableOVNIPSec              bool
	CertManagerIPSecCert        bool
	EnableLiveMigrationOptimize bool
	// EnablePort enables the Port CRD controller. The Port abstraction itself is
	// always used by pod allocation; this gate controls standalone Port resources.
	EnablePort bool

	ExternalGatewaySwitch   string
	ExternalGatewayConfigNS string
	ExternalGatewayNet      string
	ExternalGatewayVlanID   int

	GCInterval      int
	InspectInterval int

	BfdMinTx      int
	BfdMinRx      int
	BfdDetectMult int

	NodeLocalDNSIPs []string

	// used to set vpc-egress-gateway image
	Image string

	// used to set log file permission
	LogPerm string

	// TLS configuration for secure serving
	TLSMinVersion   string
	TLSMaxVersion   string
	TLSCipherSuites []string

	// Non Primary CNI flag
	EnableNonPrimaryCNI bool

	// Enforcement level of network policies (standard, lax)
	NetworkPolicyEnforcement string

	// Skip conntrack for specific destination IP CIDRs
	SkipConntrackDstCidrs string
}

// ParseFlags parses cmd args then init kubeclient and conf.
func ParseFlags() (*Configuration, error) {
	var (
		argOvnNbAddr              = pflag.String("ovn-nb-addr", "", "ovn-nb address")
		argOvnSbAddr              = pflag.String("ovn-sb-addr", "", "ovn-sb address")
		argOvnTimeout             = pflag.Int("ovn-timeout", 60, "The seconds to wait ovn command timeout")
		argOvsDbConTimeout        = pflag.Int("ovsdb-con-timeout", 3, "The seconds to wait ovsdb connect timeout")
		argOvsDbConnectMaxRetry   = pflag.Int("ovsdb-con-maxretry", 60, "The maximum number of retries for connecting to ovsdb")
		argOvsDbInactivityTimeout = pflag.Int("ovsdb-inactivity-timeout", 10, "The seconds to wait ovsdb inactivity check timeout")
		argCustCrdRetryMinDelay   = pflag.Int("cust-crd-retry-min-delay", 1, "The min delay seconds between custom crd two retries")
		argCustCrdRetryMaxDelay   = pflag.Int("cust-crd-retry-max-delay", 20, "The max delay seconds between custom crd two retries")
		argKubeConfigFile         = pflag.String("kubeconfig", "", "Path to kubeconfig file with authorization and master location information. If not set use the inCluster token.")

		argDefaultLogicalSwitch  = pflag.String("default-ls", util.DefaultSubnet, "The default logical switch name")
		argDefaultCIDR           = pflag.String("default-cidr", "10.16.0.0/16", "Default CIDR for namespace with no logical switch annotation")
		argDefaultGateway        = pflag.String("default-gateway", "", "Default gateway for default-cidr (default the first ip in default-cidr)")
		argDefaultGatewayCheck   = pflag.Bool("default-gateway-check", true, "Check switch for the default subnet's gateway")
		argDefaultLogicalGateway = pflag.Bool("default-logical-gateway", false, "Create a logical gateway for the default subnet instead of using underlay gateway. Take effect only when the default subnet is in underlay mode. (default false)")
		argDefaultExcludeIps     = pflag.String("default-exclude-ips", "", "Exclude ips in default switch (default gateway address)")

		argDefaultU2OInterconnection = pflag.Bool("default-u2o-interconnection", false, "usage for underlay to overlay interconnection")

		argClusterRouter     = pflag.String("cluster-router", util.DefaultVpc, "The router name for cluster router")
		argNodeSwitch        = pflag.String("node-switch", "join", "The name of node gateway switch which help node to access pod network")
		argNodeSwitchCIDR    = pflag.String("node-switch-cidr", "100.64.0.0/16", "The cidr for node switch")
		argNodeSwitchGateway = pflag.String("node-switch-gateway", "", "The gateway for node switch (default the first ip in node-switch-cidr)")

		argServiceClusterIPRange = pflag.String("service-cluster-ip-range", "10.96.0.0/12", "The kubernetes service cluster ip range")

		argClusterTCPLoadBalancer         = pflag.String("cluster-tcp-loadbalancer", "cluster-tcp-loadbalancer", "The name for cluster tcp loadbalancer")
		argClusterUDPLoadBalancer         = pflag.String("cluster-udp-loadbalancer", "cluster-udp-loadbalancer", "The name for cluster udp loadbalancer")
		argClusterSctpLoadBalancer        = pflag.String("cluster-sctp-loadbalancer", "cluster-sctp-loadbalancer", "The name for cluster sctp loadbalancer")
		argClusterTCPSessionLoadBalancer  = pflag.String("cluster-tcp-session-loadbalancer", "cluster-tcp-session-loadbalancer", "The name for cluster tcp session loadbalancer")
		argClusterUDPSessionLoadBalancer  = pflag.String("cluster-udp-session-loadbalancer", "cluster-udp-session-loadbalancer", "The name for cluster udp session loadbalancer")
		argClusterSctpSessionLoadBalancer = pflag.String("cluster-sctp-session-loadbalancer", "cluster-sctp-session-loadbalancer", "The name for cluster sctp session loadbalancer")

		argWorkerNum       = pflag.Int("worker-num", 3, "The parallelism of each worker")
		argEnablePprof     = pflag.Bool("enable-pprof", false, "Enable pprof")
		argPprofPort       = pflag.Int32("pprof-port", 10660, "The port to get profiling data")
		argSecureServing   = pflag.Bool("secure-serving", false, "Enable secure serving")
		argNodePgProbeTime = pflag.Int("nodepg-probe-time", 1, "The probe interval for node port-group, the unit is minute")

		argNetworkType                 = pflag.String("network-type", util.NetworkTypeGeneve, "The ovn network type")
		argDefaultProviderName         = pflag.String("default-provider-name", "provider", "The vlan or vxlan type default provider interface name")
		argDefaultInterfaceName        = pflag.String("default-interface-name", "", "The default host interface name in the vlan/vxlan type")
		argDefaultExchangeLinkName     = pflag.Bool("default-exchange-link-name", false, "exchange link names of OVS bridge and the provider nic in the default provider-network")
		argDefaultVlanName             = pflag.String("default-vlan-name", "ovn-vlan", "The default vlan name")
		argDefaultVlanID               = pflag.Int("default-vlan-id", 1, "The default vlan id")
		argLsDnatModDlDst              = pflag.Bool("ls-dnat-mod-dl-dst", true, "Set ethernet destination address for DNAT on logical switch")
		argLsCtSkipDstLportIPs         = pflag.Bool("ls-ct-skip-dst-lport-ips", true, "Skip conntrack for direct traffic between lports")
		argPodNicType                  = pflag.String("pod-nic-type", "veth-pair", "The default pod network nic implementation type")
		argEnableOvnLB                 = pflag.Bool("enable-lb", true, "Enable OVN NB load-balancer object mode: ClusterIP/NodePort VIPs are programmed directly into OVN LB tables, replacing kube-proxy. Mutually usable with --enable-lb-svc and --enable-bgp-lb-vip for their respective LB Service flows, but those modes do not require this flag")
		argEnableNP                    = pflag.Bool("enable-np", true, "Enable network policy support")
		argNPEnforcement               = pflag.String("np-enforcement", "standard", "Network policy enforcement (standard, lax), default is standard")
		argEnableEipSnat               = pflag.Bool("enable-eip-snat", true, "Enable EIP and SNAT")
		argEnableExternalVpc           = pflag.Bool("enable-external-vpc", false, "Enable external vpc support")
		argEnableEcmp                  = pflag.Bool("enable-ecmp", false, "Enable ecmp route for centralized subnet")
		argKeepVMIP                    = pflag.Bool("keep-vm-ip", true, "Whether to keep ip for kubevirt pod when pod is rebuild")
		argEnablePodLbSvc              = pflag.Bool("enable-lb-svc", false, "Enable Pod-based LoadBalancer Service mode: the controller creates a dedicated Pod per LB Service to provide external IP connectivity via iptables NAT. Mutually exclusive with --enable-bgp-lb-vip and --enable-gw-nftable-lb-svc")
		argEnableGwNftableLbSvc        = pflag.Bool("enable-gw-nftable-lb-svc", true, "Enable LoadBalancer Service backed by VPC NAT Gateway nftables share DNAT: the gateway pod serves the Service's EIP identities (its ingress IP), replacing a load-balancer Pod")
		argEnableGwNftableSvcClusterIP = pflag.Bool("enable-gw-nftable-svc-cluster-ip", true, "Serve Service ClusterIP identities through VPC NAT Gateway nftables share DNAT instead of the OVN switch load balancers")
		argEnableGwNftableLanipVip     = pflag.Bool("enable-gw-nftable-lanip-vip", true, "Additionally serve every Service bound to a VPC NAT Gateway through the gateway's lanIP (nftables): the lanIP becomes a shared frontend where Services with the same port+protocol merge their backends; needs no routes and combines with every other load balancer mode")
		argEnableBgpLbVip              = pflag.Bool("enable-bgp-lb-vip", false, "Enable BGP LB EIP mode: allocates a LoadBalancer external IP via a VIP CR (type=bgp_lb_vip) on a non-OVN subnet and announces it through the BGP speaker. No lb-svc Pod is created. Mutually exclusive with --enable-lb-svc")
		argEnableOVNLBPreferLocal      = pflag.Bool("enable-ovn-lb-prefer-local", false, "Whether to support ovn loadbalancer prefer local")
		argEnableMetrics               = pflag.Bool("enable-metrics", true, "Whether to support metrics query")
		argEnableANP                   = pflag.Bool("enable-anp", false, "Enable support for admin network policy and baseline admin network policy")
		argEnableDNSNameResolver       = pflag.Bool("enable-dns-name-resolver", false, "Enable support for DNS name resolver")
		argEnableOVNIPSec              = pflag.Bool("enable-ovn-ipsec", false, "Whether to enable ovn ipsec")
		argCertManagerIPSecCert        = pflag.Bool("cert-manager-ipsec-cert", false, "Whether to use cert-manager for signing IPSec certificates")
		argEnableLiveMigrationOptimize = pflag.Bool("enable-live-migration-optimize", true, "Whether to enable kubevirt live migration optimize")
		argEnablePort                  = pflag.Bool("enable-port", false, "Enable the Port CRD controller for independently allocated ports")

		argExternalGatewayConfigNS = pflag.String("external-gateway-config-ns", "kube-system", "The namespace of configmap external-gateway-config, default: kube-system")
		argExternalGatewaySwitch   = pflag.String("external-gateway-switch", "external", "The name of the external gateway switch which is a ovs bridge to provide external network, default: external")
		argExternalGatewayNet      = pflag.String("external-gateway-net", "external", "The name of the external network which mappings with an ovs bridge, default: external")
		argExternalGatewayVlanID   = pflag.Int("external-gateway-vlanid", 0, "The vlanId of port ln-ovn-external, default: 0")
		argNodeLocalDNSIP          = pflag.String("node-local-dns-ip", "", "Comma-separated string of nodelocal DNS ip addresses")

		argGCInterval      = pflag.Int("gc-interval", 360, "The interval between GC processes, default 360 seconds. If set to 0, GC will be disabled")
		argInspectInterval = pflag.Int("inspect-interval", 20, "The interval between inspect processes, default 20 seconds")

		argBfdMinTx      = pflag.Int("bfd-min-tx", 100, "This is the minimum interval, in milliseconds, ovn would like to use when transmitting BFD Control packets")
		argBfdMinRx      = pflag.Int("bfd-min-rx", 100, "This is the minimum interval, in milliseconds, between received BFD Control packets")
		argBfdDetectMult = pflag.Int("detect-mult", 3, "The negotiated transmit interval, multiplied by this value, provides the Detection Time for the receiving system in Asynchronous mode.")

		argImage = pflag.String("image", "", "The image for vpc-egress-gateway")

		argLogPerm = pflag.String("log-perm", "640", "The permission for the log file")

		argTLSMinVersion   = pflag.String("tls-min-version", "", "The minimum TLS version to use for secure serving. Supported values: TLS10, TLS11, TLS12, TLS13. If not set, the default is used based on the Go version.")
		argTLSMaxVersion   = pflag.String("tls-max-version", "", "The maximum TLS version to use for secure serving. Supported values: TLS10, TLS11, TLS12, TLS13. If not set, the default is used based on the Go version.")
		argTLSCipherSuites = pflag.StringSlice("tls-cipher-suites", nil, "Comma-separated list of TLS cipher suite names to use for secure serving (e.g., 'TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384'). Names must match Go's crypto/tls package. See Go documentation for available suites. If not set, defaults are used. Users are responsible for selecting secure cipher suites.")

		argNonPrimaryCNI = pflag.Bool("non-primary-cni-mode", false, "Use Kube-OVN in non primary cni mode. When true, Kube-OVN will only manage the network for network attachment definitions")

		argSkipConntrackDstCidrs = pflag.String("skip-conntrack-dst-cidrs", "", "Comma-separated list of destination IP CIDRs that should skip conntrack processing")
	)

	klogFlags := flag.NewFlagSet("klog", flag.ExitOnError)
	klog.InitFlags(klogFlags)

	// sync the glog and klog flags.
	pflag.CommandLine.VisitAll(func(f1 *pflag.Flag) {
		f2 := klogFlags.Lookup(f1.Name)
		if f2 != nil {
			value := f1.Value.String()
			if err := f2.Value.Set(value); err != nil {
				util.LogFatalAndExit(err, "failed to set pflag")
			}
		}
	})

	pflag.CommandLine.AddGoFlagSet(klogFlags)
	pflag.CommandLine.AddGoFlagSet(flag.CommandLine)
	pflag.Parse()

	config := &Configuration{
		OvnNbAddr:                      *argOvnNbAddr,
		OvnSbAddr:                      *argOvnSbAddr,
		OvnTimeout:                     *argOvnTimeout,
		OvsDbConnectTimeout:            *argOvsDbConTimeout,
		OvsDbConnectMaxRetry:           *argOvsDbConnectMaxRetry,
		OvsDbInactivityTimeout:         *argOvsDbInactivityTimeout,
		CustCrdRetryMinDelay:           *argCustCrdRetryMinDelay,
		CustCrdRetryMaxDelay:           *argCustCrdRetryMaxDelay,
		KubeConfigFile:                 *argKubeConfigFile,
		DefaultLogicalSwitch:           *argDefaultLogicalSwitch,
		DefaultCIDR:                    *argDefaultCIDR,
		DefaultGateway:                 *argDefaultGateway,
		DefaultGatewayCheck:            *argDefaultGatewayCheck,
		DefaultLogicalGateway:          *argDefaultLogicalGateway,
		DefaultU2OInterconnection:      *argDefaultU2OInterconnection,
		DefaultExcludeIps:              *argDefaultExcludeIps,
		ClusterRouter:                  *argClusterRouter,
		NodeSwitch:                     *argNodeSwitch,
		NodeSwitchCIDR:                 *argNodeSwitchCIDR,
		NodeSwitchGateway:              *argNodeSwitchGateway,
		ServiceClusterIPRange:          *argServiceClusterIPRange,
		ClusterTCPLoadBalancer:         *argClusterTCPLoadBalancer,
		ClusterUDPLoadBalancer:         *argClusterUDPLoadBalancer,
		ClusterSctpLoadBalancer:        *argClusterSctpLoadBalancer,
		ClusterTCPSessionLoadBalancer:  *argClusterTCPSessionLoadBalancer,
		ClusterUDPSessionLoadBalancer:  *argClusterUDPSessionLoadBalancer,
		ClusterSctpSessionLoadBalancer: *argClusterSctpSessionLoadBalancer,
		WorkerNum:                      *argWorkerNum,
		EnablePprof:                    *argEnablePprof,
		PprofPort:                      *argPprofPort,
		SecureServing:                  *argSecureServing,
		NetworkType:                    *argNetworkType,
		DefaultVlanID:                  *argDefaultVlanID,
		LsDnatModDlDst:                 *argLsDnatModDlDst,
		LsCtSkipDstLportIPs:            *argLsCtSkipDstLportIPs,
		DefaultProviderName:            *argDefaultProviderName,
		DefaultHostInterface:           *argDefaultInterfaceName,
		DefaultExchangeLinkName:        *argDefaultExchangeLinkName,
		DefaultVlanName:                *argDefaultVlanName,
		PodName:                        os.Getenv(util.EnvPodName),
		PodNamespace:                   os.Getenv(util.EnvPodNamespace),
		PodNicType:                     *argPodNicType,
		EnableOvnLB:                    *argEnableOvnLB,
		EnableNP:                       *argEnableNP,
		EnableEipSnat:                  *argEnableEipSnat,
		EnableExternalVpc:              *argEnableExternalVpc,
		ExternalGatewayConfigNS:        *argExternalGatewayConfigNS,
		ExternalGatewaySwitch:          *argExternalGatewaySwitch,
		ExternalGatewayNet:             *argExternalGatewayNet,
		ExternalGatewayVlanID:          *argExternalGatewayVlanID,
		EnableEcmp:                     *argEnableEcmp,
		EnableKeepVMIP:                 *argKeepVMIP,
		NodePgProbeTime:                *argNodePgProbeTime,
		GCInterval:                     *argGCInterval,
		InspectInterval:                *argInspectInterval,
		EnablePodLbSvc:                 *argEnablePodLbSvc,
		EnableGwNftableLbSvc:           *argEnableGwNftableLbSvc,
		EnableGwNftableSvcClusterIP:    *argEnableGwNftableSvcClusterIP,
		EnableGwNftableLanipVip:        *argEnableGwNftableLanipVip,
		EnableBgpLbVip:                 *argEnableBgpLbVip,
		EnableOVNLBPreferLocal:         *argEnableOVNLBPreferLocal,
		EnableMetrics:                  *argEnableMetrics,
		EnableOVNIPSec:                 *argEnableOVNIPSec,
		CertManagerIPSecCert:           *argCertManagerIPSecCert,
		EnableLiveMigrationOptimize:    *argEnableLiveMigrationOptimize,
		EnablePort:                     *argEnablePort,
		BfdMinTx:                       *argBfdMinTx,
		BfdMinRx:                       *argBfdMinRx,
		BfdDetectMult:                  *argBfdDetectMult,
		EnableANP:                      *argEnableANP,
		EnableDNSNameResolver:          *argEnableDNSNameResolver,
		Image:                          *argImage,
		LogPerm:                        *argLogPerm,
		TLSMinVersion:                  *argTLSMinVersion,
		TLSMaxVersion:                  *argTLSMaxVersion,
		TLSCipherSuites:                *argTLSCipherSuites,
		EnableNonPrimaryCNI:            *argNonPrimaryCNI,
		NetworkPolicyEnforcement:       *argNPEnforcement,
		SkipConntrackDstCidrs:          *argSkipConntrackDstCidrs,
	}
	if config.OvsDbInactivityTimeout > 0 && config.OvsDbConnectTimeout >= config.OvsDbInactivityTimeout {
		return nil, errors.New("OVS DB inactivity timeout value should be greater than reconnect timeout value")
	}

	// The gateway nftables modes default to true (this fork's intended default data plane);
	// arbitrate them against the historical switches before validating.
	resolveServiceFeatureGateDefaults(config, pflag.CommandLine.Changed)

	if err := config.validateModeFlags(); err != nil {
		return nil, err
	}

	if config.NetworkType == util.NetworkTypeVlan && config.DefaultHostInterface == "" {
		return nil, errors.New("no host nic for vlan")
	}

	if err := config.validateServiceFeatureGates(); err != nil {
		return nil, err
	}

	if config.DefaultGateway == "" {
		gw, err := util.GetGwByCidr(config.DefaultCIDR)
		if err != nil {
			klog.Error(err)
			return nil, err
		}
		config.DefaultGateway = gw
	}

	if config.DefaultExcludeIps == "" {
		config.DefaultExcludeIps = config.DefaultGateway
	}

	if config.NodeSwitchGateway == "" {
		gw, err := util.GetGwByCidr(config.NodeSwitchCIDR)
		if err != nil {
			klog.Error(err)
			return nil, err
		}
		config.NodeSwitchGateway = gw
	}

	if err := config.initKubeClient(); err != nil {
		klog.Error(err)
		return nil, err
	}

	if err := config.initKubeFactoryClient(); err != nil {
		klog.Error(err)
		return nil, err
	}

	if err := util.CheckSystemCIDR([]string{config.NodeSwitchCIDR, config.DefaultCIDR, config.ServiceClusterIPRange}); err != nil {
		klog.Error(err)
		return nil, fmt.Errorf("check system cidr failed, %w", err)
	}

	for ip := range strings.SplitSeq(*argNodeLocalDNSIP, ",") {
		if err := util.CheckNodeDNSIP(ip); err != nil {
			klog.Error(err)
			return nil, err
		}
		config.NodeLocalDNSIPs = append(config.NodeLocalDNSIPs, ip)
	}

	klog.Infof("config is %+v", config)
	return config, nil
}

func (config *Configuration) validateModeFlags() error {
	// TODO: If we need to support both modes in the future, replace this hard
	// mutual-exclusion check with explicit dispatch rules per Service behavior.
	if config.EnableBgpLbVip && config.EnablePodLbSvc {
		return errors.New("--enable-bgp-lb-vip and --enable-lb-svc are mutually exclusive")
	}

	return nil
}

// resolveServiceFeatureGateDefaults arbitrates between the default-on gateway nftables modes and
// the historical switches they replace. A switch the operator pinned on the command line always
// wins over one that merely defaults to true, and when neither side was pinned the gateway
// nftables mode takes precedence (and the replaced implementation is turned off with a warning).
// Pinning both conflicting sides stays an error raised by validateServiceFeatureGates.
func resolveServiceFeatureGateDefaults(config *Configuration, changed func(string) bool) {
	if config.EnablePodLbSvc && config.EnableGwNftableLbSvc && !changed("enable-gw-nftable-lb-svc") {
		klog.Warning("--enable-lb-svc is set: turning the default-on --enable-gw-nftable-lb-svc off (both manage the ingress IP of LoadBalancer Services)")
		config.EnableGwNftableLbSvc = false
	}
	if config.EnablePodLbSvc && config.EnableGwNftableSvcClusterIP && !changed("enable-gw-nftable-svc-cluster-ip") {
		// lb-svc pairs with the classic OVN ClusterIP data plane (it DNATs the external
		// address to the ClusterIP): keep --enable-lb on for it by yielding the gateway
		// ClusterIP mode. Pinning --enable-gw-nftable-svc-cluster-ip=true instead runs
		// lb-svc on the gateway ClusterIP data plane (--enable-lb then yields below).
		klog.Warning("--enable-lb-svc is set: turning the default-on --enable-gw-nftable-svc-cluster-ip off (the lb-svc Pod DNATs to the ClusterIP, which stays on the OVN load balancers)")
		config.EnableGwNftableSvcClusterIP = false
	}
	if config.EnableGwNftableSvcClusterIP && config.EnableOvnLB {
		switch {
		case changed("enable-lb") && changed("enable-gw-nftable-svc-cluster-ip"):
			// Both sides pinned on the command line: validateServiceFeatureGates rejects it.
		case changed("enable-lb"):
			klog.Warning("--enable-lb is set: turning the default-on --enable-gw-nftable-svc-cluster-ip off (the OVN switch load balancers keep the ClusterIP data plane)")
			config.EnableGwNftableSvcClusterIP = false
		default:
			klog.Warning("--enable-gw-nftable-svc-cluster-ip defaults to true and replaces the OVN switch load balancers: turning --enable-lb off (pass --enable-gw-nftable-svc-cluster-ip=false to restore --enable-lb)")
			config.EnableOvnLB = false
		}
	}
}

// validateServiceFeatureGates fences the LB implementations of a Service. The ownership partition
// by flag:
//
//	resource                       data plane                             flag
//	ClusterIP/NodePort VIPs        OVN switch load balancers              --enable-lb (default true; auto-off when the gateway
//	                                                                        ClusterIP mode below wins by default)
//	ingress IP of a LB Service     iptables/ipvs in a per-Service LB Pod  --enable-lb-svc
//	EIP identities of a LB Service nftables in its VPC NAT gateway pod    --enable-gw-nftable-lb-svc (default true)
//	ClusterIP of any Service       nftables in VPC NAT gateway pods       --enable-gw-nftable-svc-cluster-ip (default true)
//	lanIP frontends of all Services of a gateway   nftables in its VPC NAT gateway pod   --enable-gw-nftable-lanip-vip (default true)
//
// The lanIP switch is the only pure add-on: it serves extra frontends for the Services that
// already point at a gateway, needs no other flag, and conflicts with none (its VIPs are pod
// IPs no other implementation programs). Services that share a port+protocol on one lanIP merge
// their backends into one identity rather than conflicting.
//
// A flag gates programming only: a reconcile never creates state for a disabled implementation,
// but teardown of already-managed state runs regardless of the flag so finalizers and leftover
// rules can always be released.
//
// Below the flags, each Service picks its implementation through its own annotations (VIP
// annotations for bgp-lb-vip, the gateway+EIP annotations for the nftable gateway modes, the
// lb-svc deployment annotation for lb-svc). Mixing the annotation sets of two implementations on
// one Service is unsupported and rejected as a user error rather than reconciled.
//
// The direct conflicts, checked here or in validateModeFlags:
//
//	--enable-lb-svc ⊥ --enable-gw-nftable-lb-svc (both own the ingress IP of a LoadBalancer
//	                                            Service: per-Service LB Pod vs gateway DNAT)
//	--enable-lb-svc ⊥ --enable-bgp-lb-vip        (validateModeFlags; same ingress-IP ownership)
//	--enable-lb     ⊥ --enable-gw-nftable-svc-cluster-ip (both own the ClusterIP data plane)
//
// Everything else combines; --enable-lb + --enable-gw-nftable-lb-svc in particular is the
// upstream-recommended pair (OVN keeps the ClusterIPs, the gateway serves the LB ingress IPs).
// lb-svc pairs with --enable-gw-nftable-svc-cluster-ip as well: its Pod DNATs the external
// address to the ClusterIP, which the gateway mode then serves.
func (config *Configuration) validateServiceFeatureGates() error {
	if config.EnablePodLbSvc && !config.EnableOvnLB && !config.EnableGwNftableSvcClusterIP {
		klog.Warning("--enable-lb-svc DNATs the external address to the Service ClusterIP, but both ClusterIP data planes are off (unless kube-proxy still serves them, nothing resolves the ClusterIP)")
	}
	if config.EnablePodLbSvc && config.EnableGwNftableLbSvc {
		return errors.New("--enable-lb-svc and --enable-gw-nftable-lb-svc are mutually exclusive")
	}
	if config.EnableGwNftableSvcClusterIP && config.EnableOvnLB {
		return errors.New("--enable-gw-nftable-svc-cluster-ip and --enable-lb are mutually exclusive")
	}
	return nil
}

func (config *Configuration) initKubeClient() error {
	var cfg *rest.Config
	var err error
	if config.KubeConfigFile == "" {
		klog.Infof("no --kubeconfig, use in-cluster kubernetes config")
		cfg, err = rest.InClusterConfig()
	} else {
		cfg, err = clientcmd.BuildConfigFromFlags("", config.KubeConfigFile)
	}
	if err != nil {
		klog.Errorf("failed to build kubeconfig %v", err)
		return err
	}

	// try to connect to apiserver's tcp port
	if err = util.DialAPIServer(cfg.Host, 3*time.Second, 10); err != nil {
		klog.Errorf("failed to dial apiserver: %v", err)
		return err
	}

	cfg.QPS = 1000
	cfg.Burst = 2000
	// use cmd arg to modify timeout later
	cfg.Timeout = 30 * time.Second

	AttachNetClient, err := attachnetclientset.NewForConfig(cfg)
	if err != nil {
		klog.Errorf("init attach network client failed %v", err)
		return err
	}
	config.AttachNetClient = AttachNetClient

	// get the kubevirt client, using which kubevirt resources can be managed.
	virtClient, err := kubecli.GetKubevirtClientFromRESTConfig(cfg)
	if err != nil {
		klog.Errorf("init kubevirt client failed %v", err)
		return err
	}
	config.KubevirtClient = virtClient

	AnpClient, err := anpclientset.NewForConfig(cfg)
	if err != nil {
		klog.Errorf("init admin network policy client failed %v", err)
		return err
	}
	config.AnpClient = AnpClient

	kubeOvnClient, err := clientset.NewForConfig(cfg)
	if err != nil {
		klog.Errorf("init kubeovn client failed %v", err)
		return err
	}
	config.KubeOvnClient = kubeOvnClient

	ExtClient, err := extClientSet.NewForConfig(cfg)
	if err != nil {
		klog.Errorf("init extension client failed %v", err)
		return err
	}
	config.ExtClient = ExtClient

	cfg.ContentType = util.ContentTypeProtobuf
	cfg.AcceptContentTypes = util.AcceptContentTypes
	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		klog.Errorf("init kubernetes client failed %v", err)
		return err
	}
	config.KubeClient = kubeClient
	return nil
}

func (config *Configuration) initKubeFactoryClient() error {
	var cfg *rest.Config
	var err error
	if config.KubeConfigFile == "" {
		klog.Infof("no --kubeconfig, use in-cluster kubernetes config")
		cfg, err = rest.InClusterConfig()
	} else {
		cfg, err = clientcmd.BuildConfigFromFlags("", config.KubeConfigFile)
	}
	if err != nil {
		klog.Errorf("failed to build kubeconfig %v", err)
		return err
	}
	cfg.QPS = 1000
	cfg.Burst = 2000

	config.KubeRestConfig = cfg

	kubeOvnClient, err := clientset.NewForConfig(cfg)
	if err != nil {
		klog.Errorf("init kubeovn client failed %v", err)
		return err
	}
	config.KubeOvnFactoryClient = kubeOvnClient

	cfg.ContentType = util.ContentTypeProtobuf
	cfg.AcceptContentTypes = util.AcceptContentTypes
	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		klog.Errorf("init kubernetes client failed %v", err)
		return err
	}
	config.KubeFactoryClient = kubeClient
	return nil
}
