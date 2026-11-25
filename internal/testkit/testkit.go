package testkit

import (
	"numaweft/service"
	"numaweft/topology"
)

func Topology() topology.Topology {
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0, 1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{2, 3}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 2, CPUs: []int{4, 5}, Tier: "pmem", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 256 << 10, topology.Huge: 16 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{0: {0: 10, 1: 20, 2: 35}, 1: {0: 21, 1: 10, 2: 30}, 2: {0: 36, 1: 31, 2: 10}}
	t, err := topology.New(nodes, d)
	if err != nil {
		panic(err)
	}
	return t
}
func Service() *service.Service {
	s, err := service.New(Topology())
	if err != nil {
		panic(err)
	}
	return s
}
