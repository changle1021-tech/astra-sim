#include "astra-sim/common/AstraNetworkAPI.hh"
#include "astra-sim/system/Sys.hh"
#include "extern/memory_backend/analytical/AnalyticalMemory.hh"
#include <json/json.hpp>

#include "astra-sim/common/Logging.hh"
// The syslog sink exports macros that collide with ns-3 log-level names.
#ifdef LOG_DEBUG
#undef LOG_DEBUG
#endif
#ifdef LOG_INFO
#undef LOG_INFO
#endif
#include "entry.h"
#include "astra-sim/network_frontend/ns3/NetworkMonitor.hh"
#include "ns3/applications-module.h"
#include "ns3/core-module.h"
#include "ns3/csma-module.h"
#include "ns3/internet-module.h"
#include "ns3/network-module.h"
#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <limits>
#include <map>
#include <stdexcept>
#include <execinfo.h>
#include <fstream>
#include <iostream>
#include <queue>
#include <stdio.h>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>
#include <json/json.hpp>
#include "astra-sim/common/Logging.hh"

using namespace AstraSim;
using namespace Analytical;
using namespace std;
using namespace ns3;
using json = nlohmann::json;

static std::string save_json_to_tmp(const json& j, const std::string& name) {
  const char* dir = "tmp_mem";
  if (::mkdir(dir, 0755) == -1) {
    if (errno != EEXIST) {
      std::perror("mkdir tmp_mem");
      std::exit(1);
    }
  }
  std::string path = std::string(dir) + "/" + name + ".json";
  std::ofstream ofs(path);
  if (!ofs) {
    std::cerr << "Unable to write tmp file: " << path << "\n";
    std::exit(1);
  }
  ofs << j.dump(2);
  return path;
}


static std::vector<int> parse_serving_ranks(const std::string& text, int count) {
    std::vector<int> result;
    std::size_t start = 0;
    while (start < text.size()) {
        const auto end = text.find(',', start);
        const auto rank = std::stoi(text.substr(start, end - start));
        if (rank < 0 || rank >= count ||
            std::find(result.begin(), result.end(), rank) != result.end()) {
            throw std::invalid_argument("Invalid or duplicated serving NPU rank");
        }
        result.push_back(rank);
        if (end == std::string::npos) break;
        start = end + 1;
    }
    if (!std::is_sorted(result.begin(), result.end())) {
        throw std::invalid_argument("Serving controller ranks must be sorted");
    }
    return result;
}


/**
 * @class NS3BackendCompletionTracker
 * @brief Tracks the completion status of ranks in the NS3 backend.
 *
 * This is a hacky approach to track which ranks have completed their workload.
 * The purpose of this class is to end the ns3 simulation once all ranks have completed. 
 * The hacky approach is necessary because each ASTRASimNetwork instance only corresponds to one rank.
 * That is, someone needs to keep track of the completion status of all of the ranks.
 * Because there is no exit point once the ns3 simulator has started, 
 * we cannot implement such tracker in the main function.
 */
class NS3BackendCompletionTracker {
    public: 
        NS3BackendCompletionTracker(int num_ranks) {
            num_unfinished_ranks_ = num_ranks;
            completion_tracker_ = vector<int>(num_ranks, 0);
        }

        void mark_rank_as_finished(int rank) {
            if (completion_tracker_[rank] == 0) {
                completion_tracker_[rank] = 1;
                num_unfinished_ranks_--;
            }
            if (num_unfinished_ranks_ == 0) {
                // AstraSim::LoggerFactory::get_logger("network")
                //     ->debug("All ranks have finished. Exiting simulation.");
                // Simulator::Stop();
                // Simulator::Destroy();
                // exit(0);

                // Stop astra-sim + ns3 simulation exit. Enter idle/wait mode.
                AstraSim::LoggerFactory::get_logger("network")
                ->debug("All ranks have finished. Entering idle/wait mode.");
            }
        }

        void check_all_ranks_finished(const vector<AstraSim::Sys*>& systems) {
            // Completion notifications are sticky across serving iterations.
            const bool finished = std::all_of(systems.begin(), systems.end(),
                [](const AstraSim::Sys* sys) { return sys->workload->is_finished; });
            // check non exited system
            cout << "Checking Non-Exited Systems ..." << endl;
            if (finished){
                cout << "---------------------------" << endl;
                cout << "All Request Has Been Exited" << endl;
                cout << "---------------------------" << endl;
            }
            else{
                cout << "---------------------------" << endl;
                cout << "ERROR: Some Requests Remain" << endl;
                cout << "---------------------------" << endl;
            }
            Simulator::Stop();
            Simulator::Destroy();
            exit(finished ? 0 : 1);
        }

    private:
        int num_unfinished_ranks_;
        vector<int> completion_tracker_;
};

class ASTRASimNetwork : public AstraSim::AstraNetworkAPI {
  public:
    ASTRASimNetwork(int rank, NS3BackendCompletionTracker *completion_tracker) : AstraNetworkAPI(rank) {
        completion_tracker_ = completion_tracker;
    }

    ~ASTRASimNetwork() {}

    void sim_notify_finished() {
        // Output to file instead of stdout
        /*
        for (auto it = node_to_bytes_sent_map.begin();
             it != node_to_bytes_sent_map.end(); it++) {
            pair<int, int> p = it->first;
            if (p.second == 0) {
                cout << "All data sent from node " << p.first << " is "
                     << it->second << "\n";
            } else {
                cout << "All data received by node " << p.first << " is "
                     << it->second << "\n";
            }
        }
        */
        completion_tracker_->mark_rank_as_finished(rank);
        return;
    }

    double sim_time_resolution() {
        return 0;
    }

    void handleEvent(int dst, int cnt) {}

    AstraSim::timespec_t sim_get_time() {
        AstraSim::timespec_t timeSpec;
        timeSpec.time_res = AstraSim::NS;
        timeSpec.time_val = Simulator::Now().GetNanoSeconds();
        return timeSpec;
    }

    virtual void sim_schedule(AstraSim::timespec_t delta,
                              void (*fun_ptr)(void* fun_arg),
                              void* fun_arg) {
        Simulator::Schedule(NanoSeconds(delta.time_val), fun_ptr, fun_arg);
        return;
    }

    virtual int sim_send(void* buffer,
                         uint64_t message_size,
                         int type,
                         int dst_id,
                         int tag,
                         AstraSim::sim_request* request,
                         void (*msg_handler)(void* fun_arg),
                         void* fun_arg) {
        int src_id = rank;

        // Trigger ns3 to schedule RDMA QP event.
        send_flow(src_id, dst_id, message_size, msg_handler, fun_arg, tag, request);
        return 0;
    }

    virtual int sim_recv(void* buffer,
                         uint64_t message_size,
                         int type,
                         int src_id,
                         int tag,
                         AstraSim::sim_request* request,
                         void (*msg_handler)(void* fun_arg),
                         void* fun_arg) {
        receive_flow(src_id, rank, message_size, msg_handler, fun_arg, tag);
        return 0;
    }

    private:
    NS3BackendCompletionTracker* completion_tracker_;
};

// Command line arguments and default values.
string workload_configuration;
string system_configuration;
string network_configuration;
string memory_configuration;
string comm_group_configuration = "empty";
string logical_topology_configuration;
string start_npu_ids;
string end_npu_ids;
long long host_dispatch_latency_ns = 0;
string logging_configuration = "empty";
int num_queues_per_dim = 1;
double comm_scale = 1;
double injection_scale = 1;
bool rendezvous_protocol = false;
auto logical_dims = vector<int>();
int num_npus = 1;
auto queues_per_dim = vector<int>();
static constexpr uint64_t idle_ticks = 100;

// TODO: Migrate to yaml
void read_logical_topo_config(string network_configuration,
                              vector<int>& logical_dims) {
    ifstream inFile;
    inFile.open(network_configuration);
    if (!inFile) {
        cerr << "Unable to open file: " << network_configuration << endl;
        exit(1);
    }

    // Find the size of each dimension.
    json j;
    inFile >> j;
    if (j.contains("logical-dims")) {
        vector<string> logical_dims_str_vec = j["logical-dims"];
        for (auto logical_dims_str : logical_dims_str_vec) {
            logical_dims.push_back(stoi(logical_dims_str));
        }
    }

    // Find the number of all npus.
    stringstream dimstr;
    for (auto num_npus_per_dim : logical_dims) {
        num_npus *= num_npus_per_dim;
        dimstr << num_npus_per_dim << ",";
    }
    cout << "There are " << num_npus << " npus: " << dimstr.str() << "\n";

    queues_per_dim = vector<int>(logical_dims.size(), num_queues_per_dim);
}

bool set_pxn_mode(const string& value) {
    if (value == "off")
        pxn_mode = PxnMode::Off;
    else if (value == "sender")
        pxn_mode = PxnMode::Sender;
    else if (value == "receiver")
        pxn_mode = PxnMode::Receiver;
    else
        return false;
    return true;
}

bool set_pxn_chunk(const string& value) {
    uint64_t size;
    const auto end = value.data() + value.size();
    const auto [parsed, error] = from_chars(value.data(), end, size);
    if (error != errc{} || parsed != end || size == 0)
        return false;
    pxn_chunk_bytes = size;
    return true;
}

bool set_min_subflow_bytes(const string& value) {
    uint64_t size;
    const auto end = value.data() + value.size();
    const auto [parsed, error] = from_chars(value.data(), end, size);
    if (error != errc{} || parsed != end || size == 0)
        return false;
    min_subflow_bytes = size;
    min_subflow_bytes_explicit = true;
    return true;
}

// Read command line arguments.
void parse_args(int argc, char* argv[]) {
    CommandLine cmd;
    cmd.AddValue("workload-configuration", "Workload configuration file.",
                 workload_configuration);
    cmd.AddValue("system-configuration", "System configuration file",
                 system_configuration);
    cmd.AddValue("network-configuration", "Network configuration file",
                 network_configuration);
    cmd.AddValue("dump-routes", "Write the initial tiered routing tables to a file",
                 dump_routes_file);
    cmd.AddValue("route-policy", "JSON policy for cross-pool tier selection",
                 route_policy_file);
    cmd.AddValue("max-subflows", "Maximum subflows per send (1 by default, 0 for all interfaces)",
                 max_subflows);
    cmd.AddValue("min-subflow-bytes",
                 "Minimum bytes per subflow before splitting across interfaces (default: max(8192, packet_payload_size))",
                 MakeCallback(&set_min_subflow_bytes));
    cmd.AddValue("pxn", "Cross-rail forwarding mode (off, sender, receiver; default: off)",
                 MakeCallback(&set_pxn_mode));
    cmd.AddValue("pxn-chunk", "Positive chunk size in bytes (default: 131072)",
                 MakeCallback(&set_pxn_chunk));
    cmd.AddValue("memory-configuration", "Memory configuration file",
                 memory_configuration);
    cmd.AddValue("comm-group-configuration",
                 "Communicator group configuration file",
                 comm_group_configuration);
    cmd.AddValue("logical-topology-configuration",
                 "Logical topology configuration file",
                 logical_topology_configuration);
    cmd.AddValue("logging-configuration",
                 "Logging configuration file", 
                 logging_configuration);

    cmd.AddValue("num-queues-per-dim", "Number of queues per each dimension",
                 num_queues_per_dim);
    cmd.AddValue("comm-scale", "Communication scale", comm_scale);
    cmd.AddValue("injection-scale", "Injection scale", injection_scale);
    cmd.AddValue("rendezvous-protocol", "Whether to enable rendezvous protocol",
                 rendezvous_protocol);

    cmd.AddValue("start-npu-ids", "Serving controller ranks", start_npu_ids);
    cmd.AddValue("end-npu-ids", "Serving completion ranks", end_npu_ids);
    cmd.AddValue("host-dispatch-latency-ns", "Measured host handoff latency per forward", host_dispatch_latency_ns);
    cmd.Parse(argc, argv);
}

int main(int argc, char* argv[]) {
    LogComponentEnable("OnOffApplication", LOG_LEVEL_INFO);
    LogComponentEnable("PacketSink", LOG_LEVEL_INFO);

    cout << "ASTRA-sim + NS3" << endl;

    // Read network config and find logical dims.
    parse_args(argc, argv);
    AstraSim::LoggerFactory::init(logging_configuration);
    read_logical_topo_config(logical_topology_configuration, logical_dims);

    // Setup network & System layer.
    vector<ASTRASimNetwork*> networks(num_npus, nullptr);
    vector<AstraSim::Sys*> systems(num_npus, nullptr);
    json mem_json;
    std::ifstream rm_ifs(memory_configuration);
    rm_ifs >> mem_json;

    std::vector<std::unique_ptr<AnalyticalMemory>> memory_levels;

    // Check if the configuration is for a single memory type
    const bool is_single =
      mem_json.is_object() &&
      mem_json.contains("memory-type") &&
      mem_json.contains("mem-latency") &&
      mem_json.contains("mem-bw");
    
    if (is_single) {
      std::cout << "Single Memory Configuration Detected" << std::endl;
      memory_levels.push_back(std::make_unique<AnalyticalMemory>(memory_configuration));
    } else {
      // local memory
      if (mem_json.contains("local_mem") && mem_json["local_mem"].is_object()) {
        json j = mem_json["local_mem"];
        j["memory-location"] = "LOCAL_MEMORY";
        auto path = save_json_to_tmp(j, "local_mem");
        memory_levels.push_back(std::make_unique<AnalyticalMemory>(path));
        std::remove(path.c_str()); 
      }

      // remote memory
      if (mem_json.contains("remote_mem") && mem_json["remote_mem"].is_object()) {
        json j = mem_json["remote_mem"];
        j["memory-location"] = "REMOTE_MEMORY";
        auto path = save_json_to_tmp(j, "remote_mem");
        memory_levels.push_back(std::make_unique<AnalyticalMemory>(path));
        std::remove(path.c_str()); 
      }

      // cxl memory
      if (mem_json.contains("cxl_mem") && mem_json["cxl_mem"].is_object()) {
        json j = mem_json["cxl_mem"];
        j["memory-location"] = "CXL_MEMORY";
        auto path = save_json_to_tmp(j, "cxl_mem");
        memory_levels.push_back(std::make_unique<AnalyticalMemory>(path));
        std::remove(path.c_str()); 
      }

      ::rmdir("tmp_mem");
    }

    auto memory_apis = std::vector<AstraMemoryAPI*>();
    for (auto& mem_api : memory_levels) {
      memory_apis.push_back(mem_api.get());
    }

    NS3BackendCompletionTracker* completion_tracker = new NS3BackendCompletionTracker(num_npus);

    for (int npu_id = 0; npu_id < num_npus; npu_id++) {
        networks[npu_id] = new ASTRASimNetwork(npu_id, completion_tracker);
        systems[npu_id] = new AstraSim::Sys(
            npu_id, workload_configuration, comm_group_configuration,
            system_configuration, memory_apis, networks[npu_id], logical_dims,
            queues_per_dim, injection_scale, comm_scale, rendezvous_protocol);
    }

    // Initialize ns3 simulation.
    if (auto ok = setup_ns3_simulation(network_configuration); ok == -1) {
        std::cerr << "Fail to setup ns3 simulation." << std::endl;
        return -1;
    }
    Ns3NetworkMonitor monitor(network_configuration, n);
    AstraSim::CommTrace::instance().configure(network_configuration);

    // Tell workload layer to schedule first events.
    for (int i = 0; i < num_npus; i++) {
        systems[i]->workload->fire();
    }

    auto starts = parse_serving_ranks(start_npu_ids, num_npus);
    auto ends = parse_serving_ranks(end_npu_ids, num_npus);
    if (starts.empty()) {
        for (int rank = 0; rank < num_npus; ++rank) starts.push_back(rank);
    }
    for (int rank : ends) {
        if (std::find(starts.begin(), starts.end(), rank) != starts.end()) {
            throw std::invalid_argument("Serving start/end rank sets overlap");
        }
    }
    if (host_dispatch_latency_ns < 0) throw std::invalid_argument("Negative host dispatch latency");
    // Follow the analytical frontend: tail reports precede controller admission.
    std::vector<std::vector<Sys*>> managed_systems(starts.size());
    for (std::size_t i = 0; i < starts.size(); ++i) {
        const int upper = i + 1 < starts.size() ? starts[i + 1] : num_npus;
        for (int rank = starts[i] + 1; rank < upper; ++rank) {
            if (std::find(ends.begin(), ends.end(), rank) == ends.end()) {
                managed_systems[i].push_back(systems[rank]);
            }
        }
    }
    std::vector<std::vector<Sys*>> completion_groups(ends.size());
    for (std::size_t i = 0; i < ends.size(); ++i) {
        const int rank = ends[i];
        const auto next_start = std::upper_bound(starts.begin(), starts.end(), rank);
        if (next_start == starts.begin()) {
            throw std::invalid_argument("Serving completion rank has no matching controller");
        }
        const int first = *(next_start - 1);
        const int upper = next_start == starts.end() ? num_npus : *next_start;
        for (int peer = first; peer < upper; ++peer) {
            completion_groups[i].push_back(systems[peer]);
        }
    }
    // A managed rank in a later iteration has completed the target even if
    // it is still busy. Preserve PP lookahead while waiting for slower peers.
    auto completed_iteration = [](const std::vector<Sys*>& group, uint32_t target) {
        return std::all_of(group.begin(), group.end(), [target](const Sys* system) {
            const auto* workload = system->workload;
            return workload->iteration > target ||
                   (workload->iteration == target && workload->is_finished);
        });
    };
    std::vector<long long> pass_gen(num_npus, -1), pass_deadline(num_npus, 0),
                           last_reported_iter(num_npus, -1);
    long long state_gen = 0;
    constexpr int kSuppressionBackstop = 1000;
    int unasked_rounds = 0;
    bool exit = false;
    // Optional measured host handoff; the default follows analytical dispatch.
    struct DispatchWindow { long long ready; int expected; int assigned; };
    std::map<std::string, DispatchWindow> dispatch_windows;
    auto dispatch_workload = [&](Workload* workload, const std::string& filename,
                                 const std::vector<Sys*>& followers) {
        if (host_dispatch_latency_ns == 0) {
            workload->add_workload(filename, followers);
            return;
        }
        const auto now = ns3::Simulator::Now().GetNanoSeconds();
        auto it = dispatch_windows.find(filename);
        if (it == dispatch_windows.end()) {
            if (host_dispatch_latency_ns > std::numeric_limits<long long>::max() - now) {
                throw std::overflow_error("Host dispatch exceeds ns-3 clock range");
            }
            int expected = 0;
            for (int peer = 0; peer < num_npus; ++peer) {
                if (std::ifstream(filename + "." + std::to_string(peer) + ".et").good()) ++expected;
            }
            if (expected == 0) throw std::runtime_error("No rank graphs for host dispatch");
            it = dispatch_windows.emplace(filename, DispatchWindow{
                now + host_dispatch_latency_ns, expected, 0}).first;
        }
        const auto delay = std::max(0LL, it->second.ready - now);
        it->second.assigned += 1 + followers.size();
        if (it->second.assigned > it->second.expected) {
            throw std::runtime_error("Duplicate rank assignment during host dispatch");
        }
        if (it->second.assigned == it->second.expected) dispatch_windows.erase(it);
        if (delay == 0) workload->add_workload(filename, followers);
        else {
            // Shared rank files describe one forward: charge its host
            // handoff once, even when the completion rank is polled later.
            workload->is_sleep = true;
            workload->is_finished = false;
            ns3::Simulator::Schedule(ns3::NanoSeconds(delay), [workload, filename, followers] {
                workload->is_sleep = false;
                workload->is_finished = true;
                workload->add_workload(filename, followers);
            });
        }
    };
    auto clear_suppression = [&]() { std::fill(pass_gen.begin(), pass_gen.end(), -1); };
    auto ask = [&](int rank, const std::vector<Sys*>& followers) {
        auto* workload = systems[rank]->workload;
        const auto now = ns3::Simulator::Now().GetNanoSeconds();
        const bool eligible = pass_gen[rank] < 0 || pass_gen[rank] != state_gen ||
                              (pass_deadline[rank] > 0 && now >= pass_deadline[rank]);
        if (workload->is_sleep || !workload->is_finished || !eligible) return false;
        if (static_cast<long long>(workload->iteration) != last_reported_iter[rank]) {
            last_reported_iter[rank] = workload->iteration;
            ++state_gen;
        }
        workload->report();
        LoggerFactory::get_logger("workload")->info("Waiting");
        std::string reply;
        if (!std::getline(std::cin, reply)) {
            throw std::runtime_error("Serving frontend closed its input pipe");
        }
        if (reply == "pass" || reply.rfind("pass ", 0) == 0) {
            const auto deadline = reply.size() > 5 ? std::stoll(reply.substr(5)) : 0;
            if (deadline < 0) ++state_gen;
            pass_gen[rank] = state_gen;
            pass_deadline[rank] = std::max(0LL, deadline);
            if (deadline > now) {
                // RDMA maintenance events must not skip a known arrival.
                ns3::Simulator::Schedule(ns3::NanoSeconds(deadline - now), [] {});
            }
        } else {
            ++state_gen;
            pass_gen[rank] = -1;
            if (reply == "exit") exit = true;
            else if (reply == "done") workload->is_sleep = true;
            else dispatch_workload(workload, reply, followers);
        }
        return true;
    };
    ns3::Simulator::PreRun();
    while (!exit) {
        if (ns3::Simulator::IsFinished()) {
            ns3::Simulator::Schedule(ns3::NanoSeconds(1000000), [] {});
            clear_suppression();
        }
        ns3::Simulator::RunOneEvent();
        monitor.Sample();
        bool asked = false;
        // Drain all state-changing polls (e.g. DP barrier joins/round closures
        // returning "pass -1" or dispatching workloads) at the current timestamp
        // before falling back to the 1 ms idle-queue advance.
        while (!exit) {
            const long long gen_before = state_gen;
            bool pass_asked = false;
            for (std::size_t i = 0; i < ends.size(); ++i) {
                const int rank = ends[i];
                const auto* workload = systems[rank]->workload;
                if (!workload->is_sleep && workload->is_finished &&
                    completed_iteration(completion_groups[i], workload->iteration)) {
                    pass_asked = ask(rank, {}) || pass_asked;
                }
                if (exit) break;
            }
            if (exit) break;
            for (std::size_t i = 0; i < starts.size(); ++i) {
                pass_asked = ask(starts[i], managed_systems[i]) || pass_asked;
                if (exit) break;
            }
            asked = asked || pass_asked;
            if (state_gen == gen_before) break;
        }
        if (asked) unasked_rounds = 0;
        else if (++unasked_rounds >= kSuppressionBackstop) {
            unasked_rounds = 0;
            clear_suppression();
        }
    }
    monitor.Finish();
    AstraSim::CommTrace::instance().finish();
    fault_injector.Shutdown();
    if (pxn_mode != PxnMode::Off) {
        cout << "PXN " << (pxn_mode == PxnMode::Sender ? "sender" : "receiver")
             << " pxn_forwarded=" << pxn_forwarded
             << " pxn_direct=" << pxn_direct << '\n';
    }
    completion_tracker->check_all_ranks_finished(systems);
    return 0;
}
