#undef PGO_TRAINING
#define PATH_TO_PGO_CONFIG "path_to_pgo_config"

#include "astra-sim/common/CommTrace.hh"
#include "common.h"
#include "ns3/applications-module.h"
#include "ns3/core-module.h"
#include "ns3/error-model.h"
#include "ns3/internet-module.h"
#include "ns3/ipv4-static-routing-helper.h"
#include "ns3/packet.h"
#include "ns3/point-to-point-helper.h"
#include "ns3/qbb-helper.h"
#include <cinttypes>
#include <fstream>
#include <iostream>
#include <memory>
#include <ns3/rdma-driver.h>
#include <ns3/rdma.h>
#include <ns3/sim-setting.h>
#include <ns3/switch-node.h>
#include <queue>
#include <time.h>
#include <tuple>

using namespace ns3;
using namespace std;

/*
 * This file defines the interaction between the System layer and the NS3
 * simulator (Network layer). The system layer issues send/receive events, and
 * waits until the ns3 simulates the conclusion of these events to issue the
 * next collective communication. When ns3 simulates the conclusion of an event,
 * it will call qp_finish to lookup the maps in this file and call the callback
 * handlers. Refer to below comments for further detail.
 */

// A pending receive or aggregate send callback from the System layer.
struct MsgEvent {
  uint64_t remaining_msg_bytes;
  void *fun_arg;
  void (*msg_handler)(void *);

  void callHandler() const { msg_handler(fun_arg); }
};

struct MsgTraceInfo {
  int rank = -1;
  int dataset_id = -1;
  int stream_id = -1;
  int chunk_idx = 0;
  int phase_idx = 0;
  AstraSim::ComType phase_op = AstraSim::ComType::None;
  int step_idx = 0;
  int nccl_fid = -1;
  int src = -1;
  int dst = -1;
  int pxn_proxy = -1;
  uint64_t size_bytes = 0;
  uint64_t start_ns = 0;
  uint32_t total_subflows = 0;
  uint64_t min_fct_ns = UINT64_MAX;
  uint64_t max_fct_ns = 0;
  map<string, uint32_t> path_counts;
};

struct SubflowTraceInfo {
  uint64_t msg_id = 0;
  int leg = 0;
  int nic_hint = -1;
  string path_start;
};

struct PendingSend {
  MsgEvent event;
  size_t remaining_subflows;
  int tag;
  MsgTraceInfo trace;
};

using MsgEventKey = pair<int, pair<int, int>>; // tag, (src, dst)
using SubflowKey = tuple<uint16_t, int, int>; // source port, src, dst

enum class PxnMode { Off, Sender, Receiver };
PxnMode pxn_mode = PxnMode::Off;
uint64_t pxn_chunk_bytes = 128 * 1024;
uint64_t pxn_forwarded = 0, pxn_direct = 0;

struct PxnHost {
  int server = -1;
  int rail = -1;
};

vector<PxnHost> pxn_hosts;
map<pair<int, int>, vector<int>> pxn_peers; // (server, rail), ordered by host ID

constexpr int nvlink_tier = static_cast<int>(LinkClass::Nvlink);

void setup_pxn_hosts() {
  pxn_hosts.assign(n.GetN(), PxnHost{});
  pxn_peers.clear();
  for (uint32_t id = 0; id < n.GetN(); ++id) {
    if (n.Get(id)->GetNodeType() != 0 || pxn_hosts[id].server != -1)
      continue;
    // Follow the selected NVLink host routes to find this component.
    vector<uint32_t> component{id};
    pxn_hosts[id].server = id;
    for (size_t i = 0; i < component.size(); ++i) {
      const auto table = routes.find(n.Get(component[i]));
      if (table == routes.end())
        continue;
      for (const auto &[peer, route] : table->second) {
        auto &host = pxn_hosts[peer->GetId()];
        if (route.tier == nvlink_tier && host.server == -1) {
          host.server = id;
          component.push_back(peer->GetId());
        }
      }
    }
  }

  for (uint32_t id = 0; id < n.GetN(); ++id) {
    auto &host = pxn_hosts[id];
    const auto neighbors = nbr2if.find(n.Get(id));
    if (host.server == -1 || neighbors == nbr2if.end())
      continue;
    size_t rdma_links = 0;
    for (const auto &[peer, link] : neighbors->second) {
      if (link.linkClass != LinkClass::Rdma)
        continue;
      ++rdma_links;
      if (peer->GetNodeType() == 1)
        host.rail = peer->GetId();
    }
    if (rdma_links == 1 && host.rail != -1)
      pxn_peers[{host.server, host.rail}].push_back(id);
    else
      host.rail = -1;
  }
}

bool routes_via(int src, int dst, int tier) {
  const auto table = routes.find(n.Get(src));
  if (table == routes.end())
    return false;
  const auto route = table->second.find(n.Get(dst));
  return route != table->second.end() && route->second.tier == tier;
}

int pxn_proxy(int src, int dst) {
  const auto &source = pxn_hosts.at(src), &destination = pxn_hosts.at(dst);
  if (source.rail == -1 || destination.rail == -1 ||
      source.rail == destination.rail || !routes_via(src, dst, rdmaTier))
    return -1;

  const bool sender = pxn_mode == PxnMode::Sender;
  const auto peers = pxn_peers.find(sender ? make_pair(source.server, destination.rail)
                                           : make_pair(destination.server, source.rail));
  if (peers == pxn_peers.end())
    return -1;
  for (const int peer : peers->second) {
    if (peer != src && peer != dst &&
        routes_via(src, peer, sender ? nvlink_tier : rdmaTier) &&
        routes_via(peer, dst, sender ? rdmaTier : nvlink_tier))
      return peer;
  }
  return -1;
}

struct PxnMessage {
  int src, proxy, dst, tag;
  MsgEvent send_event;
  uint64_t unissued_bytes;
  size_t active_chunks = 0;
  bool launch_scheduled = false;
  uint64_t trace_msg_id = 0;
  MsgTraceInfo trace;
};

struct PxnChunk {
  // The shared message instance identifies the send across both legs.
  shared_ptr<PxnMessage> message;
  bool first_leg;
};

uint32_t max_subflows = 1;
uint64_t min_subflow_bytes = 8192;
bool min_subflow_bytes_explicit = false;
uint64_t next_message_id = 0;
uint64_t next_trace_msg_id = 1;
map<uint64_t, PendingSend> pending_sends;
map<SubflowKey, uint64_t> subflow_messages;
map<SubflowKey, SubflowTraceInfo> subflow_traces;
map<SubflowKey, PxnChunk> pxn_chunks;
map<pair<int, int>, uint64_t> node_to_bytes_sent_map; // rank, direction (0=send)
map<MsgEventKey, queue<MsgEvent>> sim_recv_waiting_hash;
map<MsgEventKey, uint64_t> received_msg_standby_hash;

constexpr uint16_t flow_pg = 3, flow_dport = 100;

inline Ptr<Node> get_peer_node(Ptr<NetDevice> dev) {
  if (!dev) return nullptr;
  Ptr<Channel> ch = dev->GetChannel();
  if (!ch) return nullptr;
  for (std::size_t k = 0; k < ch->GetNDevices(); ++k) {
    Ptr<NetDevice> other = ch->GetDevice(k);
    if (other != dev) return other->GetNode();
  }
  return nullptr;
}

string probe_qp_path(int src, int dst, uint16_t sport, uint16_t dport, int nic_hint) {
  if (src == dst) return to_string(src);
  if (src < 0 || dst < 0 || static_cast<uint32_t>(src) >= n.GetN() ||
      static_cast<uint32_t>(dst) >= n.GetN()) {
    return to_string(src) + ">INVALID";
  }
  Ptr<Node> src_node = n.Get(src);
  Ptr<RdmaDriver> drv = src_node->GetObject<RdmaDriver>();
  if (!drv || !drv->m_rdma) return to_string(src) + ">UNREACHABLE";
  Ptr<RdmaHw> rdma = drv->m_rdma;
  const uint32_t sip = serverAddress[src].Get();
  const uint32_t dip = serverAddress[dst].Get();
  auto rt = rdma->m_rtTable.find(dip);
  if (rt == rdma->m_rtTable.end() || rt->second.empty()) {
    return to_string(src) + ">UNREACHABLE";
  }
  const auto &nics = rt->second;
  int nic_idx = -1;
  if (nic_hint >= 0 && std::find(nics.begin(), nics.end(), nic_hint) != nics.end()) {
    nic_idx = nic_hint;
  } else {
    union {
      struct {
        uint32_t sip, dip;
        uint16_t sport, dport;
      };
      char c[12];
    } buf;
    buf.sip = sip;
    buf.dip = dip;
    buf.sport = sport;
    buf.dport = dport;
    nic_idx = nics[Hash32(buf.c, 12) % nics.size()];
  }
  if (nic_idx < 0 || static_cast<size_t>(nic_idx) >= rdma->m_nic.size() || !rdma->m_nic[nic_idx].dev) {
    return to_string(src) + ">UNREACHABLE";
  }
  string path = to_string(src);
  Ptr<Node> curr = get_peer_node(rdma->m_nic[nic_idx].dev);
  if (!curr) return path + ">UNREACHABLE";
  vector<uint32_t> visited;
  visited.push_back(static_cast<uint32_t>(src));
  for (int hop = 0; hop < 16 && curr; ++hop) {
    const uint32_t cid = curr->GetId();
    path.push_back('>');
    path += to_string(cid);
    if (cid == static_cast<uint32_t>(dst)) {
      return path;
    }
    if (std::find(visited.begin(), visited.end(), cid) != visited.end()) {
      return path + ">LOOP";
    }
    visited.push_back(cid);
    if (curr->GetNodeType() != 1) {
      return path + ">UNREACHABLE";
    }
    Ptr<SwitchNode> sw = DynamicCast<SwitchNode>(curr);
    if (!sw) return path + ">UNREACHABLE";
    int out_dev = sw->PeekOutDev(sip, dip, sport, dport);
    if (out_dev < 0 || static_cast<uint32_t>(out_dev) >= curr->GetNDevices()) {
      return path + ">UNREACHABLE";
    }
    curr = get_peer_node(curr->GetDevice(static_cast<uint32_t>(out_dev)));
  }
  return path + ">TRUNCATED";
}

string format_path_summary(const map<string, uint32_t> &path_counts) {
  string out;
  bool first = true;
  for (const auto &kv : path_counts) {
    if (!first) out.push_back(';');
    first = false;
    out += kv.first;
    out.push_back('*');
    out += to_string(kv.second);
  }
  return out;
}

uint64_t compute_standalone_fct(Ptr<RdmaQueuePair> q) {
  uint32_t sid = ip_to_node_id(q->sip), did = ip_to_node_id(q->dip);
  uint64_t base_rtt = pairRtt[sid][did], b = pairBw[sid][did];
  const uint64_t packets = q->m_size / packet_payload_size +
                           (q->m_size % packet_payload_size != 0);
  const auto total_bytes = static_cast<unsigned __int128>(q->m_size) +
      static_cast<unsigned __int128>(packets) *
      (CustomHeader::GetStaticWholeHeaderSize() - IntHeader::GetStaticSize());
  return b > 0 ? (base_rtt + total_bytes * 8000000000ULL / b) : base_rtt;
}

MsgTraceInfo make_msg_trace(int src, int dst, int proxy, uint64_t size, int tag,
                            const AstraSim::sim_request *request) {
  MsgTraceInfo info;
  info.rank = src;
  info.stream_id = tag;
  info.src = src;
  info.dst = dst;
  info.pxn_proxy = proxy;
  info.size_bytes = size;
  info.start_ns = static_cast<uint64_t>(Simulator::Now().GetNanoSeconds());
  if (request != nullptr) {
    info.dataset_id = request->trace_dataset_id;
    info.chunk_idx = request->trace_chunk_idx;
    info.phase_idx = request->trace_phase_idx;
    info.phase_op = request->trace_phase_op;
    info.step_idx = request->trace_step_idx;
    info.nccl_fid = request->trace_nccl_fid;
  }
  return info;
}

uint16_t reserve_flow_port(int src, int dst) {
  const auto rdma = n.Get(src)->GetObject<RdmaDriver>()->m_rdma;
  auto &next_port = portNumber[src][dst];
  const uint16_t first_port = next_port;
  do {
    const uint16_t port = next_port++;
    const SubflowKey key{port, src, dst};
    if (!subflow_messages.count(key) && !pxn_chunks.count(key) &&
        !rdma->GetQp(serverAddress[dst].Get(), port, flow_pg))
      return port;
  } while (next_port != first_port);
  throw runtime_error("No free RDMA source port for " + to_string(src) + " -> " + to_string(dst));
}

void start_flow_qp(int src, int dst, uint16_t port, uint64_t size, int tag,
                   bool global_metrics, int nic_hint = -1) {
  const auto src_node = n.Get(src), dst_node = n.Get(dst);
  uint32_t window = 0;
  if (has_win) {
    if (global_metrics) {
      window = maxBdp;
    } else {
      auto it_s = pairBdp.find(src_node);
      if (it_s != pairBdp.end() && it_s->second.count(dst_node))
        window = it_s->second.at(dst_node);
      else
        window = maxBdp;
    }
  }
  uint64_t rtt = maxRtt;
  if (!global_metrics) {
    auto it_r = pairRtt.find(src);
    if (it_r != pairRtt.end() && it_r->second.count(dst))
      rtt = it_r->second.at(dst);
  }
  const auto sip = serverAddress[src], dip = serverAddress[dst];
  // Preserve the former Application's Initialize -> Start event ordering and
  // node context without keeping one Application alive per completed subflow.
  Simulator::ScheduleWithContext(src_node->GetId(), Time(0), [=] {
    Simulator::Schedule(Time(0), [=] {
      const auto rdma = src_node->GetObject<RdmaDriver>()->m_rdma;
      const Callback<void> noop([] {});
      rdma->AddQueuePair(src, dst, tag, size, flow_pg, sip, dip, port,
                         flow_dport, window, rtt, noop, noop, nic_hint);
    });
  });
}

void start_pxn_leg(const shared_ptr<PxnMessage> &message, uint64_t size, bool first_leg) {
  const int src = first_leg ? message->src : message->proxy;
  const int dst = first_leg ? message->proxy : message->dst;
  const uint16_t port = reserve_flow_port(src, dst);
  const SubflowKey key{port, src, dst};
  pxn_chunks.emplace(key, PxnChunk{message, first_leg});
  if (AstraSim::CommTrace::instance().enabled()) {
    SubflowTraceInfo st;
    st.msg_id = message->trace_msg_id;
    st.leg = first_leg ? 1 : 2;
    st.nic_hint = -1;
    st.path_start = probe_qp_path(src, dst, port, flow_dport, -1);
    subflow_traces[key] = std::move(st);
  }
  start_flow_qp(src, dst, port, size, message->tag, false);
}

void start_pxn_chunk(shared_ptr<PxnMessage> message) {
  message->launch_scheduled = false;
  constexpr size_t max_active_chunks = 256;
  if (message->active_chunks == max_active_chunks)
    return;

  const uint64_t size = std::min(pxn_chunk_bytes, message->unissued_bytes);
  message->unissued_bytes -= size;
  ++message->active_chunks;
  start_pxn_leg(message, size, true);
  if (message->unissued_bytes > 0) {
    // Space leg-1 QPs by serialization time so packet round robin does not
    // make all chunks finish together. The next QP can start during the ACK RTT.
    const uint64_t bandwidth = pairBw.at(message->src).at(message->proxy);
    const uint64_t serialization_ns =
        (static_cast<unsigned __int128>(size) * 8000000000ULL + bandwidth - 1) / bandwidth;
    message->launch_scheduled = true;
    Simulator::Schedule(NanoSeconds(serialization_ns), start_pxn_chunk, message);
  }
}

void send_flow(int src, int dst, uint64_t message_size,
               void (*msg_handler)(void *), void *fun_arg, int tag,
               const AstraSim::sim_request *request = nullptr) {
  if (pxn_mode != PxnMode::Off) {
    const int proxy = message_size > 0 ? pxn_proxy(src, dst) : -1;
    if (proxy != -1) {
      ++pxn_forwarded;
      auto message = make_shared<PxnMessage>();
      message->src = src;
      message->proxy = proxy;
      message->dst = dst;
      message->tag = tag;
      message->send_event = {message_size, fun_arg, msg_handler};
      message->unissued_bytes = message_size;
      if (AstraSim::CommTrace::instance().enabled()) {
        message->trace_msg_id = next_trace_msg_id++;
        message->trace = make_msg_trace(src, dst, proxy, message_size, tag, request);
      }
      start_pxn_chunk(message);
      return;
    }
    ++pxn_direct;
  }

  if (message_size == 0) {
    Simulator::ScheduleNow(msg_handler, fun_arg);
    return;
  }

  const auto src_node = n.Get(src);
  const auto rdma = src_node->GetObject<RdmaDriver>()->m_rdma;
  const auto route = rdma->m_rtTable.find(serverAddress[dst].Get());
  const bool has_route = (route != rdma->m_rtTable.end() && !route->second.empty());
  if (!has_route && !fault_injector.HasEvents() && ib_timeout == 0) {
    throw runtime_error("No RDMA route for " + to_string(src) + " -> " + to_string(dst));
  }
  size_t count = 1;
  if (has_route) {
    const auto &interfaces = route->second;
    const uint64_t pkt = packet_payload_size > 0 ? static_cast<uint64_t>(packet_payload_size) : 1ULL;
    const uint64_t effective_min = min_subflow_bytes_explicit
        ? min_subflow_bytes
        : std::max<uint64_t>(min_subflow_bytes, pkt);
    // Split across interfaces only when each subflow carries at least effective_min bytes.
    const uint64_t by_size = std::max<uint64_t>(1, message_size / effective_min);
    count = std::min<uint64_t>(interfaces.size(), by_size);
    if (max_subflows != 0)
      count = std::min<size_t>(count, max_subflows);
  }
  const uint64_t message_id = next_message_id++;
  PendingSend ps{{message_size, fun_arg, msg_handler}, count, tag, {}};
  uint64_t trace_mid = 0;
  if (AstraSim::CommTrace::instance().enabled()) {
    trace_mid = next_trace_msg_id++;
    ps.trace = make_msg_trace(src, dst, -1, message_size, tag, request);
    ps.trace.total_subflows = static_cast<uint32_t>(count);
  }
  pending_sends.emplace(message_id, std::move(ps));

  const uint64_t pkt = packet_payload_size > 0 ? static_cast<uint64_t>(packet_payload_size) : 0ULL;
  const bool packet_aligned = (count > 1 && pkt > 0 && message_size >= count * pkt);
  const uint64_t full_pkts = packet_aligned ? (message_size / pkt) : 0ULL;
  const uint64_t tail_rem = packet_aligned ? (message_size % pkt) : 0ULL;
  const uint64_t base_pkts = packet_aligned ? (full_pkts / count) : 0ULL;
  const uint64_t extra_pkts = packet_aligned ? (full_pkts % count) : 0ULL;

  for (size_t i = 0; i < count; ++i) {
    uint64_t size;
    if (count == 1) {
      size = message_size;
    } else if (packet_aligned) {
      size = (base_pkts + (i < extra_pkts ? 1ULL : 0ULL)) * pkt +
             (i + 1 == count ? tail_rem : 0ULL);
    } else {
      size = message_size / count + (i < message_size % count);
    }
    const uint16_t port = reserve_flow_port(src, dst);
    const int nic_hint = (has_route && count > 1) ? route->second[i] : -1;
    const SubflowKey key{port, src, dst};
    subflow_messages.emplace(key, message_id);
    if (AstraSim::CommTrace::instance().enabled()) {
      SubflowTraceInfo st;
      st.msg_id = trace_mid;
      st.leg = 0;
      st.nic_hint = nic_hint;
      st.path_start = probe_qp_path(src, dst, port, flow_dport, nic_hint);
      subflow_traces[key] = std::move(st);
    }
    start_flow_qp(src, dst, port, size, tag, global_t == 1, nic_hint);
  }
}

void receive_flow(int src, int dst, uint64_t message_size,
                  void (*msg_handler)(void *), void *fun_arg, int tag) {
  const MsgEventKey key{tag, {src, dst}};
  auto standby = received_msg_standby_hash.find(key);
  if (standby != received_msg_standby_hash.end()) {
    const uint64_t consumed = std::min(message_size, standby->second);
    message_size -= consumed;
    standby->second -= consumed;
    if (standby->second == 0)
      received_msg_standby_hash.erase(standby);
  }
  if (message_size == 0)
    msg_handler(fun_arg);
  else
    sim_recv_waiting_hash[key].push({message_size, fun_arg, msg_handler});
}

// Subflow bytes satisfy posted receives for the same tag and endpoints in FIFO order.
void notify_receiver_receive_data(int src, int dst, uint64_t message_size, int tag) {
  node_to_bytes_sent_map[{dst, 1}] += message_size;
  const MsgEventKey key{tag, {src, dst}};
  uint64_t remaining_bytes = message_size;
  while (remaining_bytes > 0) {
    auto it = sim_recv_waiting_hash.find(key);
    if (it == sim_recv_waiting_hash.end()) {
      received_msg_standby_hash[key] += remaining_bytes;
      break;
    }
    auto &waiting = it->second;
    auto &event = waiting.front();
    if (remaining_bytes < event.remaining_msg_bytes) {
      event.remaining_msg_bytes -= remaining_bytes;
      break;
    }
    remaining_bytes -= event.remaining_msg_bytes;
    const MsgEvent completed_event = event;
    waiting.pop();
    if (waiting.empty())
      sim_recv_waiting_hash.erase(it);
    // A callback can post another receive for this key.
    completed_event.callHandler();
  }
}

void qp_finish_print_log(FILE *fout, Ptr<RdmaQueuePair> q) {
  if (!fout)
    return;
  uint32_t sid = ip_to_node_id(q->sip), did = ip_to_node_id(q->dip);
  uint64_t base_rtt = pairRtt[sid][did], b = pairBw[sid][did];
  const uint64_t packets = q->m_size / packet_payload_size +
                           (q->m_size % packet_payload_size != 0);
  const auto total_bytes = static_cast<unsigned __int128>(q->m_size) +
      static_cast<unsigned __int128>(packets) *
      (CustomHeader::GetStaticWholeHeaderSize() - IntHeader::GetStaticSize());
  const uint64_t standalone_fct = base_rtt + total_bytes * 8000000000ULL / b;
  // sip, dip, sport, dport, size (B), start_time, fct (ns), standalone_fct (ns)
  fprintf(fout, "%08x %08x %u %u %" PRIu64 " %" PRId64 " %" PRId64 " %" PRIu64 "\n",
          q->sip.Get(), q->dip.Get(),
          q->sport, q->dport, q->m_size, q->startTime.GetTimeStep(),
          (Simulator::Now() - q->startTime).GetTimeStep(), standalone_fct);
  fflush(fout);
}

void finish_pxn_leg(const PxnChunk &chunk, uint64_t size) {
  const auto &message = chunk.message;
  if (chunk.first_leg) {
    start_pxn_leg(message, size, false);
  } else {
    --message->active_chunks;
    if (message->unissued_bytes > 0 && !message->launch_scheduled)
      start_pxn_chunk(message);
    if (AstraSim::CommTrace::instance().enabled() &&
        message->unissued_bytes == 0 && message->active_chunks == 0) {
      const auto &tr = message->trace;
      const uint64_t now_ns = static_cast<uint64_t>(Simulator::Now().GetNanoSeconds());
      const uint64_t min_f = tr.min_fct_ns == UINT64_MAX ? 0 : tr.min_fct_ns;
      AstraSim::CommTrace::instance().record_message(
          message->trace_msg_id, tr.rank, tr.dataset_id, tr.stream_id,
          tr.chunk_idx, tr.phase_idx, tr.phase_op, tr.step_idx, tr.nccl_fid,
          tr.src, tr.dst, tr.pxn_proxy, tr.size_bytes, tr.total_subflows,
          tr.start_ns, now_ns, min_f, tr.max_fct_ns,
          format_path_summary(tr.path_counts));
    }
  }

  // Count only the logical sender's bytes at its mode-specific completion point.
  if (chunk.first_leg == (pxn_mode == PxnMode::Receiver)) {
    message->send_event.remaining_msg_bytes -= size;
    node_to_bytes_sent_map[{message->src, 0}] += size;
    if (message->send_event.remaining_msg_bytes == 0)
      message->send_event.callHandler();
  }
  if (!chunk.first_leg)
    notify_receiver_receive_data(message->src, message->dst, size, message->tag);
}

// SetupNetwork registers qp_finish on each RDMA driver's QpComplete trace.
void qp_finish(FILE *fout, Ptr<RdmaQueuePair> q) {
  uint32_t sid = ip_to_node_id(q->sip), did = ip_to_node_id(q->dip);
  qp_finish_print_log(fout, q);

  // remove rxQp from the receiver.
  Ptr<Node> dstNode = n.Get(did);
  Ptr<RdmaDriver> rdma = dstNode->GetObject<RdmaDriver>();
  rdma->m_rdma->DeleteRxQp(q->sip.Get(), q->m_pg, q->sport);

  const SubflowKey key{q->sport, sid, did};
  SubflowTraceInfo st;
  bool has_trace = false;
  uint64_t sf_fct_ns = 0;
  uint64_t sf_standalone_ns = 0;
  string sf_path_end;
  if (AstraSim::CommTrace::instance().enabled()) {
    auto st_it = subflow_traces.find(key);
    if (st_it != subflow_traces.end()) {
      st = std::move(st_it->second);
      subflow_traces.erase(st_it);
      has_trace = true;
      sf_fct_ns = static_cast<uint64_t>((Simulator::Now() - q->startTime).GetTimeStep());
      sf_standalone_ns = compute_standalone_fct(q);
      sf_path_end = probe_qp_path(sid, did, q->sport, q->dport, st.nic_hint);
      AstraSim::CommTrace::instance().record_subflow(
          st.msg_id, st.leg, sid, did, q->sport, q->dport, q->m_size,
          static_cast<uint64_t>(q->startTime.GetTimeStep()), sf_fct_ns,
          sf_standalone_ns, st.path_start, sf_path_end);
    }
  }

  auto pxn = pxn_chunks.find(key);
  if (pxn != pxn_chunks.end()) {
    const PxnChunk chunk = std::move(pxn->second);
    pxn_chunks.erase(pxn);
    if (has_trace) {
      auto &tr = chunk.message->trace;
      tr.total_subflows += 1;
      if (sf_fct_ns < tr.min_fct_ns) tr.min_fct_ns = sf_fct_ns;
      if (sf_fct_ns > tr.max_fct_ns) tr.max_fct_ns = sf_fct_ns;
      tr.path_counts[st.path_start] += 1;
    }
    finish_pxn_leg(chunk, q->m_size);
    return;
  }

  auto subflow = subflow_messages.find(key);
  if (subflow == subflow_messages.end())
    throw runtime_error("Missing RDMA message for completed subflow " +
                        to_string(sid) + " -> " + to_string(did) +
                        ", source port " + to_string(q->sport));
  const uint64_t message_id = subflow->second;
  subflow_messages.erase(subflow);
  auto &send = pending_sends.at(message_id);
  const int tag = send.tag;
  if (has_trace) {
    auto &tr = send.trace;
    if (sf_fct_ns < tr.min_fct_ns) tr.min_fct_ns = sf_fct_ns;
    if (sf_fct_ns > tr.max_fct_ns) tr.max_fct_ns = sf_fct_ns;
    tr.path_counts[st.path_start] += 1;
  }
  if (q->m_size > send.event.remaining_msg_bytes)
    throw runtime_error("RDMA subflow bytes exceed message size");
  send.event.remaining_msg_bytes -= q->m_size;
  node_to_bytes_sent_map[{sid, 0}] += q->m_size;
  if (--send.remaining_subflows == 0) {
    if (send.event.remaining_msg_bytes != 0)
      throw runtime_error("RDMA subflow bytes do not sum to message size");
    if (has_trace) {
      const auto &tr = send.trace;
      const uint64_t now_ns = static_cast<uint64_t>(Simulator::Now().GetNanoSeconds());
      const uint64_t min_f = tr.min_fct_ns == UINT64_MAX ? 0 : tr.min_fct_ns;
      AstraSim::CommTrace::instance().record_message(
          st.msg_id, tr.rank, tr.dataset_id, tr.stream_id, tr.chunk_idx,
          tr.phase_idx, tr.phase_op, tr.step_idx, tr.nccl_fid, tr.src, tr.dst,
          tr.pxn_proxy, tr.size_bytes, tr.total_subflows, tr.start_ns, now_ns,
          min_f, tr.max_fct_ns, format_path_summary(tr.path_counts));
    }
    const MsgEvent event = send.event;
    pending_sends.erase(message_id);
    event.callHandler();
  }

  notify_receiver_receive_data(sid, did, q->m_size, tag);
}

int setup_ns3_simulation(string network_configuration) {
  if (!ReadConf(network_configuration))
    return -1;

  SetConfig();

  if (!SetupNetwork(qp_finish)) {
    return -1;
  }

  if (pxn_mode != PxnMode::Off)
    setup_pxn_hosts();

  return 0;
}
