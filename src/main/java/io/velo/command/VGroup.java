package io.velo.command;

import java.util.ArrayList;

import io.activej.net.socket.tcp.ITcpSocket;

import io.velo.BaseCommand;
import io.velo.reply.ErrorReply;
import io.velo.reply.Reply;

/**
 * Handles Redis commands starting with letter 'V'.
 * This class is part of command organization where commands are grouped alphabetically.
 */
public class VGroup extends BaseCommand {
    /**
     * Creates a new V-group command handler.
     *
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public VGroup(String cmd, byte[][] data, ITcpSocket socket) {
        super(cmd, data, socket);
    }

    /**
     * Parses slot information from the command.
     *
     * @param cmd        the command name
     * @param data       the command arguments
     * @param slotNumber current slot number
     * @return list containing slot with key hash, or empty list
     */
    @Override
    public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        ArrayList<SlotWithKeyHash> slotWithKeyHashList = new ArrayList<>();
        return slotWithKeyHashList;
    }

    private static final int limit = 10;

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public Reply handle() {
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }
}
