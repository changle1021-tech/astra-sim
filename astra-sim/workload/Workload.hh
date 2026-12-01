/******************************************************************************
This source code is licensed under the MIT license found in the
LICENSE file in the root directory of this source tree.
*******************************************************************************/

#ifndef __WORKLOAD_HH__
#define __WORKLOAD_HH__

#include <memory>
#include <string>
#include <unordered_map>
#include <queue>

#include "astra-sim/system/Callable.hh"
#include "astra-sim/system/CommunicatorGroup.hh"
#include "astra-sim/workload/HardwareResource.hh"
#include "extern/graph_frontend/chakra/src/feeder/et_feeder.h"

namespace AstraSim {

class Sys;
class DataSet;

class Workload : public Callable {
  public:
    Workload(Sys* sys,
             std::string et_filename,
             std::string comm_group_filename);
    ~Workload();

    // communicator groups
    void initialize_comm_group(std::string comm_group_filename);

    // event-based simulation
    void issue_dep_free_nodes();
    void issue(std::shared_ptr<Chakra::ETFeederNode> node);
    void issue_replay(std::shared_ptr<Chakra::ETFeederNode> node);
    // void issue_remote_mem(std::shared_ptr<Chakra::ETFeederNode> node); integrated into issue_mem
    void issue_mem(std::shared_ptr<Chakra::ETFeederNode> node);
    void issue_comp(std::shared_ptr<Chakra::ETFeederNode> node);
    void issue_comm(std::shared_ptr<Chakra::ETFeederNode> node);
    void skip_invalid(std::shared_ptr<Chakra::ETFeederNode> node);
    void call(EventType event, CallData* data);
    void fire();
    void add_workload(const std::string& new_filename, const std::vector<Sys*>& systems);
    void sleep_workload(const std::vector<Sys*>& systems);

    // stats
    void report();

    Chakra::ETFeeder* et_feeder;
    CommunicatorGroup* comm_group;
    HardwareResource* hw_resource;
    Sys* sys;
    std::unordered_map<int, uint64_t> collective_comm_node_id_map;
    std::unordered_map<int, DataSet*> collective_comm_wrapper_map;
    bool is_finished;
    uint32_t iteration;
    std::string filename;

    bool is_sleep;
    std::queue<std::string> pending_workloads;

    struct ActiveCollTrace {
        uint64_t group_seq = 0;
        uint64_t involved_mask = 0;
        uint64_t et_node_id = 0;
        std::string et_node_name;
        std::string workload_id;
        uint32_t iteration = 0;
        std::string comm_type;
        std::string algo;
        uint64_t comm_size = 0;
        uint64_t start_ns = 0;
    };
    struct ActiveP2pTrace {
        int dataset_id = -1;
        uint64_t p2p_seq = 0;
        uint64_t et_node_id = 0;
        std::string et_node_name;
        std::string workload_id;
        uint32_t iteration = 0;
        uint64_t comm_size = 0;
        uint64_t start_ns = 0;
    };
    std::unordered_map<uint64_t, uint64_t> comm_group_seq_by_mask;
    std::unordered_map<int, ActiveCollTrace> active_coll_traces;
    std::unordered_map<uint64_t, ActiveP2pTrace> active_p2p_traces;
    uint64_t p2p_send_seq = 0;
};

}  // namespace AstraSim

#endif /* __WORKLOAD_HH__ */
