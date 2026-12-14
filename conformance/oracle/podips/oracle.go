// Pod IP oracle: upstream Kubelet.sortPodIPs (pkg/kubelet/kubelet_pods.go:2051)
// and the host-IP block at the end of generateAPIPodStatus (:2005-2040),
// copied verbatim below because they are methods on *Kubelet. The only edits
// replace kl.nodeIPs / kl.getHostIPsAnyWay() / kl.recorder with the case's
// inputs and a captured message. utilnode.GetNodeHostIPs, utilnet and
// kubecontainer.IsHostNetworkPod are the real functions.
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"os"

	v1 "k8s.io/api/core/v1"
	kubecontainer "k8s.io/kubernetes/pkg/kubelet/container"
	utilnode "k8s.io/kubernetes/pkg/util/node"
	utilnet "k8s.io/utils/net"
)

type Case struct {
	ID          string           `json:"id"`
	Kind        string           `json:"kind"`
	NodeIPs     []string         `json:"node_ips"`
	PodIPs      []string         `json:"pod_ips"`
	HostNetwork bool             `json:"host_network"`
	Addresses   []v1.NodeAddress `json:"addresses"`
	Status      v1.PodStatus     `json:"status"`
}

type Out struct {
	ID       string      `json:"id"`
	IPs      []string    `json:"ips,omitempty"`
	Error    bool        `json:"error,omitempty"`
	Mismatch string      `json:"mismatch,omitempty"`
	HostIP   string      `json:"hostIP,omitempty"`
	HostIPs  []v1.HostIP `json:"hostIPs,omitempty"`
	PodIP    string      `json:"podIP,omitempty"`
	PodIPs   []v1.PodIP  `json:"podIPs,omitempty"`
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []Case
	if err := json.Unmarshal(raw, &cases); err != nil {
		panic(err)
	}
	outs := []Out{}
	for _, c := range cases {
		o := Out{ID: c.ID}
		switch c.Kind {
		case "sort":
			var nodeIPs []net.IP
			for _, s := range c.NodeIPs {
				nodeIPs = append(nodeIPs, utilnet.ParseIPSloppy(s))
			}
			o.IPs = sortPodIPs(nodeIPs, c.PodIPs)
			if o.IPs == nil {
				o.IPs = []string{}
			}
		case "host":
			node := &v1.Node{Status: v1.NodeStatus{Addresses: c.Addresses}}
			hostIPs, err := utilnode.GetNodeHostIPs(node)
			if err != nil {
				o.Error = true
			} else {
				s := &c.Status
				if s.HostIP != "" {
					if utilnet.IPFamilyOfString(s.HostIP) != utilnet.IPFamilyOf(hostIPs[0]) {
						o.Mismatch = fmt.Sprintf("Kubelet detected an IPv%s node IP (%s), but the cloud provider selected an IPv%s node IP (%s); pass an explicit `--node-ip` to kubelet to fix this.",
							utilnet.IPFamilyOfString(s.HostIP), s.HostIP, utilnet.IPFamilyOf(hostIPs[0]), hostIPs[0].String())
					}
				}
				s.HostIP = hostIPs[0].String()
				s.HostIPs = []v1.HostIP{{IP: s.HostIP}}
				if len(hostIPs) == 2 {
					s.HostIPs = append(s.HostIPs, v1.HostIP{IP: hostIPs[1].String()})
				}
				pod := &v1.Pod{Spec: v1.PodSpec{HostNetwork: c.HostNetwork}}
				if kubecontainer.IsHostNetworkPod(pod) {
					if s.PodIP == "" {
						s.PodIP = hostIPs[0].String()
						s.PodIPs = []v1.PodIP{{IP: s.PodIP}}
					}
					if len(hostIPs) == 2 && len(s.PodIPs) == 1 {
						if utilnet.IPFamilyOfString(s.PodIPs[0].IP) != utilnet.IPFamilyOf(hostIPs[1]) {
							s.PodIPs = append(s.PodIPs, v1.PodIP{IP: hostIPs[1].String()})
						}
					}
				}
				o.HostIP, o.HostIPs, o.PodIP, o.PodIPs = s.HostIP, s.HostIPs, s.PodIP, s.PodIPs
			}
		}
		outs = append(outs, o)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(outs); err != nil {
		panic(err)
	}
}

// sortPodIPs is Kubelet.sortPodIPs with kl.nodeIPs passed in.
func sortPodIPs(nodeIPs []net.IP, podIPs []string) []string {
	ips := make([]string, 0, 2)
	var validPrimaryIP, validSecondaryIP func(ip net.IP) bool
	if len(nodeIPs) == 0 || utilnet.IsIPv4(nodeIPs[0]) {
		validPrimaryIP = utilnet.IsIPv4
		validSecondaryIP = utilnet.IsIPv6
	} else {
		validPrimaryIP = utilnet.IsIPv6
		validSecondaryIP = utilnet.IsIPv4
	}

	// We parse and re-stringify the IPs in case the values from CRI use an irregular format.
	for _, ipStr := range podIPs {
		ip := utilnet.ParseIPSloppy(ipStr)
		if validPrimaryIP(ip) {
			ips = append(ips, ip.String())
			break
		}
	}
	for _, ipStr := range podIPs {
		ip := utilnet.ParseIPSloppy(ipStr)
		if validSecondaryIP(ip) {
			ips = append(ips, ip.String())
			break
		}
	}
	return ips
}
