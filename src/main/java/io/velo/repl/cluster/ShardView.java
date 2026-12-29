package io.velo.repl.cluster;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/**
 * An immutable view of one {@link Shard} in the published {@link TopologySnapshot}.
 * <p>
 * Holds no reference to the live {@link Shard}: the slot ranges and nodes are defensive copies taken at
 * publish time, so a snapshot reader never races a control-plane mutation.
 *
 * @param shardIndex the position of the shard in the published snapshot
 * @param slotRanges the client slot ranges owned by this shard, defensively copied
 * @param nodes      the nodes of this shard, defensively copied
 */
public record ShardView(int shardIndex, @NotNull List<SlotRange> slotRanges, @NotNull List<NodeView> nodes) {

    /**
     * Builds the view from the live shard, defensively copying its ranges and nodes.
     *
     * @param shardIndex the position of the shard in the published snapshot
     * @param shard      the live shard
     */
    ShardView(int shardIndex, @NotNull Shard shard) {
        this(shardIndex, copyRanges(shard), copyNodes(shard));
    }

    private static @NotNull List<SlotRange> copyRanges(@NotNull Shard shard) {
        var list = shard.getMultiSlotRange().getList();
        var copied = new ArrayList<SlotRange>(list.size());
        for (var range : list) {
            var copy = new SlotRange();
            copy.setBegin(range.begin);
            copy.setEnd(range.end);
            copied.add(copy);
        }
        return List.copyOf(copied);
    }

    private static @NotNull List<NodeView> copyNodes(@NotNull Shard shard) {
        var list = shard.getNodes();
        var copied = new ArrayList<NodeView>(list.size());
        for (var node : list) {
            copied.add(new NodeView(node));
        }
        return List.copyOf(copied);
    }

    /**
     * Checks whether this shard owns the given client slot.
     *
     * @param toClientSlot the client slot
     * @return true if one of the ranges contains the slot
     */
    public boolean contains(int toClientSlot) {
        for (var range : slotRanges) {
            if (toClientSlot >= range.begin && toClientSlot <= range.end) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the host of this shard's first master node.
     *
     * @return the host of this shard's first master node, or null when the shard has no master
     */
    public @Nullable String masterHost() {
        var node = firstMaster();
        return node == null ? null : node.host();
    }

    /**
     * Returns the port of this shard's first master node.
     *
     * @return the port of this shard's first master node, or 0 when the shard has no master
     */
    public int masterPort() {
        var node = firstMaster();
        return node == null ? 0 : node.port();
    }

    /**
     * Returns the view of this shard's local node if present.
     *
     * @return the view of this shard's local node, or null when this shard does not contain the local node
     */
    public @Nullable NodeView mySelfNode() {
        for (var node : nodes) {
            if (node.isMySelf()) {
                return node;
            }
        }
        return null;
    }

    /**
     * Returns the CLUSTER NODES formatted slot range lines for all nodes in this shard, mirroring
     * {@link Shard#clusterNodesSlotRangeList()} on the published view.
     *
     * @return the list of formatted node lines
     */
    public @NotNull List<String> clusterNodesSlotRangeList() {
        List<String> list = new ArrayList<>();
        if (slotRanges.isEmpty()) {
            for (var node : nodes) {
                list.add(node.nodeInfoPrefix() + " - ");
            }
        } else {
            var allSlotRange = slotRanges.stream().map(SlotRange::toString).reduce((a, b) -> a + " " + b).orElse("");
            for (var node : nodes) {
                list.add(node.nodeInfoPrefix() + " - " + allSlotRange);
            }
        }
        return list;
    }

    /**
     * Returns the view of this shard's first master node.
     *
     * @return the view of this shard's first master node, or null when the shard has no master
     */
    public @Nullable NodeView masterNode() {
        return firstMaster();
    }

    private @Nullable NodeView firstMaster() {
        for (var node : nodes) {
            if (node.isMaster()) {
                return node;
            }
        }
        return null;
    }
}
