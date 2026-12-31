// Copyright 2019 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package operator

import (
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
)

// ApplyOperatorStep applies operator step. Only for test purpose.
func ApplyOperatorStep(region *core.RegionInfo, op *Operator) *core.RegionInfo {
	_ = op.Start()
	if step := op.Check(region); step != nil {
		switch s := step.(type) {
		case TransferLeader:
			region = region.Clone(core.WithLeader(region.GetStorePeer(s.ToStore)))
		case AddPeer:
			if region.GetStorePeer(s.ToStore) != nil {
				panic("Add peer that exists")
			}
			peer := &metapb.Peer{
				Id:      s.PeerID,
				StoreId: s.ToStore,
			}
			region = region.Clone(core.WithAddPeer(peer))
		case RemovePeer:
			if region.GetStorePeer(s.FromStore) == nil {
				panic("Remove peer that doesn't exist")
			}
			if region.GetLeader().GetStoreId() == s.FromStore {
				panic("Cannot remove the leader peer")
			}
			region = region.Clone(core.WithRemoveStorePeer(s.FromStore))
		case AddLearner:
			if region.GetStorePeer(s.ToStore) != nil {
				panic("Add learner that exists")
			}
			peer := &metapb.Peer{
				Id:      s.PeerID,
				StoreId: s.ToStore,
				Role:    metapb.PeerRole_Learner,
			}
			region = region.Clone(core.WithAddPeer(peer))
		case PromoteLearner:
			if region.GetStoreLearner(s.ToStore) == nil {
				panic("Promote peer that doesn't exist")
			}
			peer := &metapb.Peer{
				Id:      s.PeerID,
				StoreId: s.ToStore,
			}
			region = region.Clone(core.WithRemoveStorePeer(s.ToStore), core.WithAddPeer(peer))
		case ChangePeerV2Enter:
			if len(s.PromoteLearners)+len(s.DemoteVoters) == 1 {
				// A single change does not enter the joint state.
				region = setPeerRoles(region, s.PromoteLearners, metapb.PeerRole_Voter, s.DemoteVoters, metapb.PeerRole_Learner)
			} else {
				region = setPeerRoles(region, s.PromoteLearners, metapb.PeerRole_IncomingVoter, s.DemoteVoters, metapb.PeerRole_DemotingVoter)
			}
		case ChangePeerV2Leave:
			region = setPeerRoles(region, s.PromoteLearners, metapb.PeerRole_Voter, s.DemoteVoters, metapb.PeerRole_Learner)
		default:
			panic("Unknown operator step")
		}
	}
	return region
}

func setPeerRoles(region *core.RegionInfo, promoted []PromoteLearner, promotedRole metapb.PeerRole, demoted []DemoteVoter, demotedRole metapb.PeerRole) *core.RegionInfo {
	set := func(storeID uint64, role metapb.PeerRole) {
		p := region.GetStorePeer(storeID)
		if p == nil {
			panic("Change the role of a peer that doesn't exist")
		}
		np := &metapb.Peer{Id: p.GetId(), StoreId: storeID, Role: role, IsWitness: p.GetIsWitness()}
		opts := []core.RegionCreateOption{core.WithRemoveStorePeer(storeID), core.WithAddPeer(np)}
		if region.GetLeader().GetStoreId() == storeID {
			opts = append(opts, core.WithLeader(np))
		}
		region = region.Clone(opts...)
	}
	for _, pl := range promoted {
		set(pl.ToStore, promotedRole)
	}
	for _, dv := range demoted {
		set(dv.ToStore, demotedRole)
	}
	return region
}

// ApplyOperator applies  Only for test purpose.
func ApplyOperator(mc *mockcluster.Cluster, op *Operator) {
	origin := mc.GetRegion(op.RegionID())
	region := origin
	for !op.IsEnd() {
		region = ApplyOperatorStep(region, op)
	}
	mc.PutRegion(region)
	for id := range region.GetStoreIDs() {
		mc.UpdateStoreStatus(id)
	}
	for id := range origin.GetStoreIDs() {
		mc.UpdateStoreStatus(id)
	}
}
