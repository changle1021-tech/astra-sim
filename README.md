# ASTRA-sim 2.0
[ASTRA-sim](https://astra-sim.github.io/) is a distributed machine learning system simulator developed by Intel, Meta, and Georgia Tech. It enables the systematic study of challenges in modern deep learning systems, allowing for the exploration of bottlenecks and the development of efficient methodologies for large DNN models across diverse future platforms.

The previous version, ASTRA-sim 1.0, is available in the `ASTRA-sim-1.0` [branch](https://github.com/astra-sim/astra-sim/tree/ASTRA-sim-1.0).

Here is a concise visual summary of our simulator:
![alt text](https://github.com/astra-sim/astra-sim/blob/master/docs/images/astrasim_overview_codesign.png)

For a comprehensive understanding of the tool, and to gain insights into its capabilities, please visit our [website](https://astra-sim.github.io/).

For information on how to use ASTRA-sim, please visit our [Wiki](https://astra-sim.github.io/astra-sim-docs/index.html).

ASTRA-sim accepts Chakra Execution Traces as workload-layer inputs. For details, please visit [Chakra Github](https://github.com/mlcommons/chakra).

We appreciate your interest and support in ASTRA-sim!

## LLMServingSim collective scopes

In this fork, collectives described by Chakra's `involved_dim` attribute use
independent stream-tag counters for each dimension scope. A TP-only operation
does not advance an EP operation's sequence, so an idle DP member can omit its
logits gather without breaking the next shared EP wave. Counters persist across
batch graphs, overlapping scopes have distinct tags, and namespace exhaustion
fails explicitly rather than wrapping. Source/destination ranks distinguish
disjoint groups. Explicit communicator handling and timing models are unchanged.

Rebuild this backend when updating LLMServingSim's idle-head execution contract;
an older binary's global counter is not compatible with that omission.

## LLMServingSim iteration completion

LLMServingSim uses the first rank of each instance to admit work and the last
rank to report instance completion. The analytical and ns-3 frontends delay that tail
report until every rank in the instance has completed the same workload
iteration. A managed rank already executing a later iteration counts as having
completed the target, so pipeline overlap is preserved while an imbalanced TP
rank can no longer be hidden by faster boundary ranks.
Rebuild the ns-3 executable to apply the same completion contract there.

The ns-3 serving loop is kept in `astra-sim/network_frontend/ns3/AstraSimNetwork.cc`.
It follows the analytical frontend's controller/follower assignment, tail
completion and `pass`/`done`/`exit` protocol, using ns-3 for event stepping.

## Serving network monitoring

The ns-3 serving frontend can record per-port packet throughput and sampled
RDMA QP sending rates using existing device and completion traces. Monitoring
observes the serving event loop without scheduling extra simulator events.
`ENABLE_NETWORK_MONITOR` enables the generated `BW_MON_FILE`, `RATE_MON_FILE`
and `NETWORK_MONITOR_SUMMARY_FILE`; `BW_MON_INTERVAL_NS` and
`QP_MON_INTERVAL_NS` set positive sampling intervals in nanoseconds. The
LLMServingSim frontend supplies these settings and paths. Packet tracing is
independent. Rebuild the ns-3 executable after updating this frontend.

Port samples include idle intervals and a final partial interval, with each
physical peer identified separately even for parallel links. Bytes include
headers and control traffic; TX is counted at transmission start and RX at
successful MAC reception. QP zero-rate records mark actual completion, while
positive rates describe congestion-control settings rather than measured
throughput. See LLMServingSim's ns-3 backend guide and
`scripts/ns3-network-plots.py` for output schemas and offline HTML charts.

## Logical collective links

The congestion-unaware analytical frontend accepts an optional
`collective_networks` mapping in its network YAML. Supported keys are
`all_reduce`, `all_gather` and `reduce_scatter`; each value names another network
YAML, resolved relative to the containing file unless absolute. Override files
must retain the base topology and rank dimensions, and use finite positive
bandwidths and finite nonnegative latencies. The selected operation must use
`ring` or `oneRing` in the system configuration.

Each stream retains its original collective type so AllReduce's internal
scatter/gather phases use the AllReduce link. Only the network delay function
is selected: message sizes, rank groups and local reduction costs are unchanged.
Missing operations and point-to-point traffic use the common network. This is
an effective analytical link model, not NCCL channel or grouped-launch emulation.

## Expert-region trace dependencies

The bundled Chakra converter preserves the dependency chain across every
collective on an expert marker. LLMServingSim's native MoE components rely on
that ordering between routing, dispatch, experts, combine and finalization.
Update and reinstall the converter together with the frontend; the logical
collectives remain analytical tasks, not a model of NCCL grouped kernel launches.

## Explicit pipeline payloads

The bundled Chakra converter accepts explicit per-boundary transfer sizes for
LLMServingSim models such as GLM-5.3-Flash, whose mHC handoff includes residual
streams and mixing metadata. Reinstall the converter after updating this
submodule; traces without explicit sizes retain their existing transfer rules.

## Contact Us

For any questions about using ASTRA-sim, you can email the ASTRA-sim User Mailing List: astrasim-users@googlegroups.com

To join the mailing list, please fill out the following form: https://forms.gle/18KVS99SG3k9CGXm6
