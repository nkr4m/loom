package com.loom.saga.engine;

import com.loom.common.exception.LoomException;

final class WorkflowAbortException extends LoomException {

    WorkflowAbortException(String message) {
        super(message);
    }

    WorkflowAbortException(String message, Throwable cause) {
        super(message, cause);
    }

    static boolean isPresentIn(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof WorkflowAbortException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }
}