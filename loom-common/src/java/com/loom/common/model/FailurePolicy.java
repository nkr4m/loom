package com.loom.common.model;

public enum FailurePolicy {
    /**
     * Default: Fail the parent batch immediately, abort pending siblings,
     * and trigger bottom-up compensation for completed siblings and ancestors.
     */
    ABORT_PARENT,

    /**
     * Mark this node as FAILED, record its error, and allow siblings
     * and the parent batch to continue normally.
     */
    IGNORE_AND_PROCEED,
    
    COMPENSATE, // Abort workflow and roll back completed nodes
    IGNORE      // Mark node FAILED, but let the parent workflow continue
}