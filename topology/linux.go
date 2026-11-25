package topology

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// DiscoverLinux reads a sysfs-like tree. root is normally /sys/devices/system/node.
// It never writes policy and is intentionally useful with author-owned fixtures.
func DiscoverLinux(root string, basePageSize, hugePageSize uint64) (Topology, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return Topology{}, err
	}
	ids := []int{}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "node") {
			continue
		}
		id, err := strconv.Atoi(strings.TrimPrefix(e.Name(), "node"))
		if err == nil {
			ids = append(ids, id)
		}
	}
	sort.Ints(ids)
	if len(ids) == 0 {
		return Topology{}, fmt.Errorf("no node directories in %s", root)
	}
	nodes := []Node{}
	dist := map[int]map[int]uint32{}
	for _, id := range ids {
		path := filepath.Join(root, fmt.Sprintf("node%d", id))
		cpus, err := parseListFile(filepath.Join(path, "cpulist"))
		if err != nil {
			return Topology{}, fmt.Errorf("node %d cpulist: %w", id, err)
		}
		meminfo, err := os.ReadFile(filepath.Join(path, "meminfo"))
		if err != nil {
			return Topology{}, fmt.Errorf("node %d meminfo: %w", id, err)
		}
		capBytes, err := parseMemTotal(string(meminfo))
		if err != nil {
			return Topology{}, fmt.Errorf("node %d: %w", id, err)
		}
		distanceRaw, err := os.ReadFile(filepath.Join(path, "distance"))
		if err != nil {
			return Topology{}, fmt.Errorf("node %d distance: %w", id, err)
		}
		fields := strings.Fields(string(distanceRaw))
		if len(fields) != len(ids) {
			return Topology{}, fmt.Errorf("node %d distance has %d values, want %d", id, len(fields), len(ids))
		}
		dist[id] = map[int]uint32{}
		for i, s := range fields {
			v, err := strconv.ParseUint(s, 10, 32)
			if err != nil {
				return Topology{}, err
			}
			dist[id][ids[i]] = uint32(v)
		}
		nodes = append(nodes, Node{ID: id, CPUs: cpus, Tier: "dram", Online: true, Capacity: map[PageKind]uint64{Base: capBytes, Huge: 0}, PageSize: map[PageKind]uint64{Base: basePageSize, Huge: hugePageSize}})
	}
	return New(nodes, dist)
}

func parseListFile(path string) ([]int, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseCPUList(strings.TrimSpace(string(b)))
}
func ParseCPUList(s string) ([]int, error) {
	seen := map[int]bool{}
	var out []int
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		bounds := strings.Split(part, "-")
		if len(bounds) > 2 {
			return nil, fmt.Errorf("invalid range %q", part)
		}
		a, err := strconv.Atoi(bounds[0])
		if err != nil || a < 0 {
			return nil, fmt.Errorf("invalid cpu %q", part)
		}
		b := a
		if len(bounds) == 2 {
			b, err = strconv.Atoi(bounds[1])
			if err != nil || b < a {
				return nil, fmt.Errorf("invalid range %q", part)
			}
		}
		for i := a; i <= b; i++ {
			if !seen[i] {
				seen[i] = true
				out = append(out, i)
			}
		}
	}
	sort.Ints(out)
	return out, nil
}
func parseMemTotal(s string) (uint64, error) {
	for _, line := range strings.Split(s, "\n") {
		if !strings.Contains(line, "MemTotal:") {
			continue
		}
		f := strings.Fields(line)
		for i, v := range f {
			if v == "MemTotal:" && i+1 < len(f) {
				n, err := strconv.ParseUint(f[i+1], 10, 64)
				if err != nil {
					return 0, err
				}
				return n * 1024, nil
			}
		}
	}
	return 0, fmt.Errorf("MemTotal not found")
}
