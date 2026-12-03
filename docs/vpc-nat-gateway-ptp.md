# VPC NAT 网关：创建不分配 IP 的 net1

适用于已启用 Multus 和 VPC NAT 网关的集群。先确认所有可能承载网关的节点都已安装本 PR 镜像提供的 `/opt/cni/bin/ptp`。上游 v1.9.1 的原版 `ptp` 不能省略 IPAM。

## 创建 NAD 和外部 Subnet

以下示例在已有的 `kube-system` 命名空间创建 NAD。将 YAML 保存为 `natgw-ptp.yaml`，按环境替换示例外网地址段后执行 `kubectl apply -f natgw-ptp.yaml`。

```yaml
apiVersion: k8s.cni.cncf.io/v1
kind: NetworkAttachmentDefinition
metadata:
  name: natgw-ptp
  namespace: kube-system
spec:
  config: |
    {"cniVersion":"1.0.0","name":"natgw-ptp","type":"ptp"}
---
apiVersion: kubeovn.io/v1
kind: Subnet
metadata:
  name: natgw-external
spec:
  provider: natgw-ptp.kube-system
  cidrBlock: 192.0.2.0/24
  gateway: 192.0.2.1
```

NAD 不带 `ipam` 时，网关 Pod 不会从该 Subnet 占用地址，地址只留给 EIP 分配；NAD 带 `ipam` 时仍按原逻辑为 Pod 分配。升级前创建的无 IPAM `ptp` 网关会被重建一次，其 Pod 之前占用的外网地址随之释放。

`provider` 的格式是 `<NAD 名称>.<NAD 命名空间>`。Subnet 的 `cidrBlock` 和 `gateway` 描述外部网络；它们不是 veth 两端的互联地址，`ptp` 不会据此为 `net1` 配置地址或默认路由。

## 在网关中引用

创建 `VpcNatGateway` 时，保留实际的 `vpc`、内网 `subnet` 和 `lanIp`，在 `spec` 中加入以下字段。`externalSubnets` 引用 **Subnet 名称**，不是 NAD 名称。

```yaml
spec:
  externalSubnets:
    - natgw-external
  noDefaultEIP: true
```

网关的外部接入模式只由 `externalSubnets` 第一个 Subnet 的 NAD 类型决定：`ptp` 走 routed-veth，其余走 macvlan 路径，不需要 controller 参数或网关注解。列表中后续的 Subnet 不会挂到网关 Pod，也不参与模式判断；列表为空时使用默认的 `ovn-vpc-external-network`，模式由它的 NAD 决定。`ovn.kubernetes.io/vpc_nat_gw_external_attachment_mode` 由 controller 写到网关 Pod 上，在 `VpcNatGateway` 上设置无效。

网关 Pod 就绪后，在业务流程配置地址之前运行：

```sh
kubectl -n <网关命名空间> exec <网关Pod> -- ip -br link show dev net1
kubectl -n <网关命名空间> exec <网关Pod> -- ip -4 addr show dev net1
kubectl -n <网关命名空间> exec <网关Pod> -- ip -4 route show dev net1
```

预期 `net1` 为 `UP`，没有 `inet` 地址或 IPv4 路由。另一端是节点上的 veth，不需要创建 TAP 或网桥。Pod 重建后会得到新的 veth；后配的互联地址、路由和其他业务配置需要由网关侧重新下发。
