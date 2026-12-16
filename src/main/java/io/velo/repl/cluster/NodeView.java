package io.velo.repl.cluster;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * An immutable view of one {@link Node} in the published {@link TopologySnapshot}.
 * <p>
 * Holds no reference to the live {@link Node}, so a snapshot reader never races a control-plane mutation.
 *
 * @param nodeId       the node id of the live node — the fixed id when assigned, the computed host/port
 *                     derived id otherwise, exactly like {@link Node#nodeId()}
 * @param host         the announced host
 * @param port         the announced port
 * @param isMaster     true if the node is a master
 * @param isMySelf     true if the node is this local node
 * @param followNodeId the node id this replica follows, or null
 * @param slaveIndex   the replica index within its shard
 */
public record NodeView(@Nullable String nodeId, String host, int port, boolean isMaster,
                       boolean isMySelf, @Nullable String followNodeId, int slaveIndex) {

    /**
     * Builds the view from the live node, copying every field and the computed node id.
     *
     * @param node the live node
     */
    NodeView(@Nullable Node node) {
        this(node == null ? null : node.nodeId(),
                node == null ? null : node.host,
                node == null ? 0 : node.port,
                node != null && node.isMaster(),
                node != null && node.isMySelf(),
                node == null ? null : node.getFollowNodeId(),
                node == null ? 0 : node.getSlaveIndex());
    }

    /**
     * Returns the Redis CLUSTER NODES style prefix of this node, mirroring {@link Node#nodeInfoPrefix()}.
     *
     * @return the formatted prefix
     */
    public @NotNull String nodeInfoPrefix() {
        return nodeId() + " " + host + ":" + port + " " +
                (isMySelf ? "myself," : "") +
                (isMaster ? "master" : "slave") +
                (isMaster ? "" : " " + followNodeId);
    }
}
