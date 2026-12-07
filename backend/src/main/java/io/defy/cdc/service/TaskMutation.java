package io.defy.cdc.service;

/** Only known inactive states may be edited/deleted. New or uncertain states fail closed. */
public final class TaskMutation {
    private TaskMutation() {}
    public static final String INACTIVE = "('DRAFT','FINISHED','FAILED','CANCELED','LOST')";
}
