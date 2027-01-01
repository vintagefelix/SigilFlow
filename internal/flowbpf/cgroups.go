// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PodInfo is the Kubernetes identity resolved for a container cgroup.
type PodInfo struct {
	Namespace   string
	Pod         string
	Container   string
	UID         string
	ContainerID string
	HasSidecar  bool // the Pod has a flow-agent container
	IsSidecar   bool // this cgroup is the flow-agent container itself
}

// Label returns the namespace/pod/container triple used in metrics.
func (p PodInfo) Label() string {
	if p.Namespace == "" && p.Pod == "" {
		return ""
	}
	return p.Namespace + "/" + p.Pod + "/" + p.Container
}

var podUIDPattern = regexp.MustCompile(`^pod([0-9a-fA-F-]{32,36})$`)

// CgroupResolver maps cgroup v2 inode IDs and Linux process comms to Kubernetes
// Pod identities by walking the node cgroupfs, reading the Pod list from the
// API server and (when hostProc is available) reading /proc/<pid>/comm.
type CgroupResolver struct {
	root        string
	hostProc    string
	kubeBase    string
	token       string
	client      *http.Client
	mu          sync.RWMutex
	byCgroup    map[uint64]PodInfo
	byPodUID    map[string]podMeta
	byComm      map[string]PodInfo
	lastRefresh time.Time
}

type podMeta struct {
	Namespace  string
	Name       string
	UID        string
	Containers map[string]string // container name -> containerID hex
	Comms      map[string]string // container name -> expected process comm
	HasSidecar bool
}

// NewCgroupResolver creates a resolver rooted at cgroupRoot (usually /sys/fs/cgroup).
// When useInCluster is true it reads the Kubernetes service account token and CA
// from the standard in-cluster locations.
func NewCgroupResolver(cgroupRoot string, useInCluster bool) (*CgroupResolver, error) {
	r := &CgroupResolver{
		root:     cgroupRoot,
		hostProc: "/proc",
		client:   &http.Client{Timeout: 5 * time.Second},
		byCgroup: make(map[uint64]PodInfo),
		byPodUID: make(map[string]podMeta),
		byComm:   make(map[string]PodInfo),
	}
	if useInCluster {
		host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" {
			return nil, fmt.Errorf("KUBERNETES_SERVICE_HOST is unset")
		}
		if port == "" {
			port = "443"
		}
		r.kubeBase = "https://" + host + ":" + port
		token, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
		if err != nil {
			return nil, fmt.Errorf("read service account token: %w", err)
		}
		r.token = strings.TrimSpace(string(token))
		ca, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
		if err != nil {
			return nil, fmt.Errorf("read service account CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(ca) {
			return nil, fmt.Errorf("service account CA is invalid")
		}
		r.client.Transport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}
	}
	return r, nil
}

// SetHostProc configures the path to the host's /proc (e.g. /host/proc).
func (r *CgroupResolver) SetHostProc(path string) { r.hostProc = path }

// SetAPI configures a custom Kubernetes API endpoint and client (used in tests).
func (r *CgroupResolver) SetAPI(base, token string, client *http.Client) {
	r.kubeBase = base
	r.token = token
	if client != nil {
		r.client = client
	}
}

type podList struct {
	Items []struct {
		Metadata struct {
			UID       string `json:"uid"`
			Namespace string `json:"namespace"`
			Name      string `json:"name"`
		} `json:"metadata"`
		Spec struct {
			Containers []struct {
				Name    string `json:"name"`
				Image   string `json:"image"`
				Command []string `json:"command"`
			} `json:"containers"`
		} `json:"spec"`
		Status struct {
			ContainerStatuses []struct {
				Name        string `json:"name"`
				ContainerID string `json:"containerID"`
			} `json:"containerStatuses"`
		} `json:"status"`
	} `json:"items"`
}

func normalizeUID(s string) string { return strings.ReplaceAll(strings.TrimSpace(s), "-", "") }

func commFromImage(image string) string {
	image = image[strings.LastIndex(image, "/")+1:]
	if i := strings.IndexByte(image, ':'); i >= 0 {
		image = image[:i]
	}
	if i := strings.IndexByte(image, '@'); i >= 0 {
		image = image[:i]
	}
	if len(image) > 15 {
		image = image[:15]
	}
	return image
}

func commFromCommand(cmd []string, image string) string {
	if len(cmd) > 0 && cmd[0] != "" {
		base := filepath.Base(cmd[0])
		if len(base) > 15 {
			base = base[:15]
		}
		return base
	}
	return commFromImage(image)
}

func (r *CgroupResolver) fetchPods() error {
	if r.kubeBase == "" {
		return nil
	}
	req, err := http.NewRequest(http.MethodGet, strings.TrimRight(r.kubeBase, "/")+"/api/v1/pods", nil)
	if err != nil {
		return err
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("query Kubernetes pods: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("query Kubernetes pods: HTTP %d", resp.StatusCode)
	}
	var list podList
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		return fmt.Errorf("decode Kubernetes pods: %w", err)
	}
	pods := make(map[string]podMeta, len(list.Items))
	for _, item := range list.Items {
		uid := normalizeUID(item.Metadata.UID)
		if uid == "" {
			continue
		}
		meta := podMeta{
			Namespace:  item.Metadata.Namespace,
			Name:       item.Metadata.Name,
			UID:        uid,
			Containers: make(map[string]string),
			Comms:      make(map[string]string),
		}
		for _, c := range item.Spec.Containers {
			if c.Name == "flow-agent" {
				meta.HasSidecar = true
			}
			meta.Comms[c.Name] = commFromCommand(c.Command, c.Image)
		}
		for _, st := range item.Status.ContainerStatuses {
			id := st.ContainerID
			if idx := strings.LastIndex(id, "/"); idx >= 0 {
				id = id[idx+1:]
			}
			meta.Containers[st.Name] = id
		}
		pods[uid] = meta
	}
	r.mu.Lock()
	r.byPodUID = pods
	r.mu.Unlock()
	return nil
}

// commsInCgroup reads process comms from /proc/<pid>/comm for PIDs in the leaf cgroup.
func commsInCgroup(hostProc, cgroupPath string) []string {
	if hostProc == "" {
		return nil
	}
	b, err := os.ReadFile(filepath.Join(cgroupPath, "cgroup.procs"))
	if err != nil {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	for _, field := range strings.Fields(string(b)) {
		if _, err := strconv.Atoi(field); err != nil {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(hostProc, field, "comm"))
		if err != nil {
			continue
		}
		comm := strings.TrimSpace(string(raw))
		if comm != "" && !seen[comm] {
			seen[comm] = true
			out = append(out, comm)
		}
	}
	return out
}

// Refresh rescans cgroupfs and refreshes the Kubernetes Pod metadata.
func (r *CgroupResolver) Refresh() error {
	if err := r.fetchPods(); err != nil {
		return err
	}
	found := make(map[uint64]PodInfo)
	comms := make(map[string]PodInfo)
	err := filepath.WalkDir(r.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // cgroupfs is live; tolerate directories disappearing mid-walk
		}
		if !d.IsDir() {
			return nil
		}
		m := podUIDPattern.FindStringSubmatch(filepath.Base(path))
		if m == nil {
			return nil
		}
		uid := normalizeUID(m[1])
		entries, err := os.ReadDir(path)
		if err != nil {
			return nil
		}
		r.mu.RLock()
		meta := r.byPodUID[uid]
		r.mu.RUnlock()
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			leaf := filepath.Join(path, e.Name())
			leafIno, err := inodeOf(leaf)
			if err != nil {
				continue
			}
			info := PodInfo{UID: uid, ContainerID: e.Name()}
			if meta.UID != "" {
				info.Namespace, info.Pod = meta.Namespace, meta.Name
				info.HasSidecar = meta.HasSidecar
				for name, id := range meta.Containers {
					if id != "" && (id == e.Name() || strings.HasPrefix(id, e.Name()) || strings.HasPrefix(e.Name(), id)) {
						info.Container = name
						if name == "flow-agent" {
							info.IsSidecar = true
						}
						break
					}
				}
			}
			// Only map comms of managed app containers; sidecars and unmanaged
			// containers must never enter flow_app_comm.
			if info.HasSidecar && !info.IsSidecar {
				if expected := meta.Comms[info.Container]; expected != "" {
					comms[expected] = info
				}
				for _, comm := range commsInCgroup(r.hostProc, leaf) {
					comms[comm] = info
				}
			}
			found[leafIno] = info
		}
		return filepath.SkipDir
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.byCgroup = found
	r.byComm = comms
	r.lastRefresh = time.Now()
	r.mu.Unlock()
	return nil
}

// Lookup returns the Pod identity for a cgroup v2 inode ID.
func (r *CgroupResolver) Lookup(cgroupID uint64) (PodInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	info, ok := r.byCgroup[cgroupID]
	return info, ok
}

// LookupByComm returns the Pod identity for a Linux process comm name.
func (r *CgroupResolver) LookupByComm(comm string) (PodInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	info, ok := r.byComm[comm]
	return info, ok
}

// ManagedCgroupIDs returns cgroup IDs of app containers in Pods that also run
// a flow-agent sidecar (excluding the sidecar container itself).
func (r *CgroupResolver) ManagedCgroupIDs() []uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var ids []uint64
	for id, info := range r.byCgroup {
		if info.HasSidecar && !info.IsSidecar {
			ids = append(ids, id)
		}
	}
	return ids
}

// ManagedComms returns process comms of managed app containers.
func (r *CgroupResolver) ManagedComms() [][]byte {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out [][]byte
	for comm, info := range r.byComm {
		if info.HasSidecar && !info.IsSidecar {
			out = append(out, []byte(comm))
		}
	}
	return out
}

// LastRefresh returns the timestamp of the last successful cgroupfs scan.
func (r *CgroupResolver) LastRefresh() time.Time {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.lastRefresh
}
