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
     * On a parent batch, still rolls back its own children, then stops the cascade.
     */
    IGNORE_AND_PROCEED,

    /**
     * Emergency brake: Fail and tear down the entire workflow to the root,
     * bypassing any intermediate IGNORE_AND_PROCEED parent boundaries.
     */
    ABORT_WORKFLOW
}