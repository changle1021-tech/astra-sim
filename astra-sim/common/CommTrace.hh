#pragma once

#include <atomic>
#include <cstdint>
#include <fstream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>

#include "astra-sim/common/Common.hh"

namespace AstraSim {

// Passive, zero-event-overhead tracer for per-collective, per-message, and
// per-QP subflow events. Disabled by default (ENABLE_COMM_TRACE=0).
class CommTrace {
  public:
    static CommTrace& instance() {
        static CommTrace inst;
        return inst;
    }

    inline bool enabled() const { return level_ > 0; }
    inline int level() const { return level_; }

    void configure(const std::string& configuration_path) {
        std::ifstream input(configuration_path);
        if (!input) {
            return;
        }
        std::map<std::string, std::string> settings;
        std::string line;
        while (std::getline(input, line)) {
            std::istringstream row(line);
            std::string key, value;
            if (row >> key >> value) {
                settings[key] = value;
            }
        }
        auto it = settings.find("ENABLE_COMM_TRACE");
        if (it == settings.end() || it->second == "0" || it->second.empty()) {
            level_ = 0;
            return;
        }
        int lvl = std::stoi(it->second);
        if (lvl <= 0) {
            level_ = 0;
            return;
        }
        level_ = (lvl >= 2) ? 2 : 1;
        open_file(coll_out_, settings.at("COMM_COLL_TRACE_FILE"));
        open_file(msg_out_, settings.at("COMM_MSG_TRACE_FILE"));
        coll_out_ << "rank,coll_kind,group_seq,involved_mask,dataset_id,workload_id,"
                     "iteration,et_node_id,et_node_name,comm_type,algo,"
                     "comm_size_bytes,num_chunks,start_ns,end_ns\n";
        msg_out_ << "msg_id,rank,dataset_id,stream_id,chunk_idx,phase_idx,phase_op,"
                    "step_idx,nccl_fid,src,dst,pxn_proxy,size_bytes,subflow_cnt,"
                    "start_ns,end_ns,min_subflow_fct_ns,max_subflow_fct_ns,paths_summary\n";
        if (level_ >= 2) {
            open_file(flow_out_, settings.at("COMM_FLOW_TRACE_FILE"));
            flow_out_ << "msg_id,leg,src,dst,sport,dport,size_bytes,start_ns,"
                         "fct_ns,standalone_fct_ns,path_start,path_end\n";
        }
    }

    // Allocate negative synthetic dataset IDs for PP P2P sends so DataSet::id_auto_increment
    // is never modified when CommTrace is enabled vs disabled.
    int next_p2p_dataset_id() { return next_p2p_id_--; }

    static const char* com_type_name(ComType t) {
        switch (t) {
        case ComType::Reduce_Scatter:
            return "REDUCE_SCATTER";
        case ComType::All_Gather:
            return "ALL_GATHER";
        case ComType::All_Reduce:
            return "ALL_REDUCE";
        case ComType::All_to_All:
            return "ALL_TO_ALL";
        case ComType::All_Reduce_All_to_All:
            return "ALL_REDUCE_ALL_TO_ALL";
        case ComType::None:
        default:
            return "NONE";
        }
    }

    static std::string sanitize_csv(const std::string& raw) {
        std::string out;
        out.reserve(raw.size());
        for (char c : raw) {
            if (c == ',' || c == '\n' || c == '\r') {
                out.push_back('_');
            } else {
                out.push_back(c);
            }
        }
        return out;
    }

    static std::string extract_workload_id(const std::string& filepath) {
        if (filepath.empty()) return "";
        // Strip trailing filename (e.g. ".../dp_A_batch0/llm.0.et" -> "dp_A_batch0")
        auto slash = filepath.find_last_of('/');
        if (slash == std::string::npos) return sanitize_csv(filepath);
        auto prev_slash = filepath.find_last_of('/', slash > 0 ? slash - 1 : 0);
        if (prev_slash == std::string::npos || prev_slash == slash) {
            return sanitize_csv(filepath.substr(0, slash));
        }
        return sanitize_csv(filepath.substr(prev_slash + 1, slash - prev_slash - 1));
    }

    void record_collective(int rank,
                           const char* coll_kind,
                           uint64_t group_seq,
                           uint64_t involved_mask,
                           int dataset_id,
                           const std::string& workload_id,
                           uint32_t iteration,
                           uint64_t et_node_id,
                           const std::string& et_node_name,
                           const std::string& comm_type,
                           const std::string& algo,
                           uint64_t comm_size_bytes,
                           int num_chunks,
                           uint64_t start_ns,
                           uint64_t end_ns) {
        if (level_ <= 0) return;
        coll_out_ << rank << ',' << coll_kind << ',' << group_seq << ','
                  << involved_mask << ',' << dataset_id << ','
                  << sanitize_csv(workload_id) << ',' << iteration << ','
                  << et_node_id << ',' << sanitize_csv(et_node_name) << ','
                  << sanitize_csv(comm_type) << ',' << sanitize_csv(algo) << ','
                  << comm_size_bytes << ',' << num_chunks << ','
                  << start_ns << ',' << end_ns << '\n';
    }

    void record_message(uint64_t msg_id,
                        int rank,
                        int dataset_id,
                        int stream_id,
                        int chunk_idx,
                        int phase_idx,
                        ComType phase_op,
                        int step_idx,
                        int nccl_fid,
                        int src,
                        int dst,
                        int pxn_proxy,
                        uint64_t size_bytes,
                        uint32_t subflow_cnt,
                        uint64_t start_ns,
                        uint64_t end_ns,
                        uint64_t min_subflow_fct_ns,
                        uint64_t max_subflow_fct_ns,
                        const std::string& paths_summary) {
        if (level_ <= 0) return;
        msg_out_ << msg_id << ',' << rank << ',' << dataset_id << ','
                 << stream_id << ',' << chunk_idx << ',' << phase_idx << ','
                 << com_type_name(phase_op) << ',' << step_idx << ','
                 << nccl_fid << ',' << src << ',' << dst << ',' << pxn_proxy << ','
                 << size_bytes << ',' << subflow_cnt << ',' << start_ns << ','
                 << end_ns << ',' << min_subflow_fct_ns << ','
                 << max_subflow_fct_ns << ',' << sanitize_csv(paths_summary) << '\n';
    }

    void record_subflow(uint64_t msg_id,
                        int leg,
                        int src,
                        int dst,
                        uint16_t sport,
                        uint16_t dport,
                        uint64_t size_bytes,
                        uint64_t start_ns,
                        uint64_t fct_ns,
                        uint64_t standalone_fct_ns,
                        const std::string& path_start,
                        const std::string& path_end) {
        if (level_ < 2) return;
        flow_out_ << msg_id << ',' << leg << ',' << src << ',' << dst << ','
                  << sport << ',' << dport << ',' << size_bytes << ','
                  << start_ns << ',' << fct_ns << ',' << standalone_fct_ns << ','
                  << path_start << ',' << path_end << '\n';
    }

    void finish() {
        if (level_ <= 0) return;
        coll_out_.flush();
        msg_out_.flush();
        if (level_ >= 2) {
            flow_out_.flush();
        }
    }

  private:
    CommTrace() = default;

    static void open_file(std::ofstream& out, const std::string& path) {
        out.exceptions(std::ios::badbit | std::ios::failbit);
        out.open(path);
    }

    int level_ = 0;
    int next_p2p_id_ = -2;
    std::ofstream coll_out_;
    std::ofstream msg_out_;
    std::ofstream flow_out_;
};

}  // namespace AstraSim
