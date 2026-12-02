package io.velo.reply;

/**
 * Sealed result hierarchy returned by command handlers: either a concrete serializable {@link Reply}
 * or a pending {@link AsyncReply}.
 */
public sealed interface CommandResult permits Reply, AsyncReply {
}
